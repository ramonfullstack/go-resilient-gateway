// Package idempotency makes non-idempotent requests (POST, PATCH) safe to
// retry: the first response for an Idempotency-Key is stored and replayed
// for later requests that carry the same key and the same body.
package idempotency

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"net/http"
	"sync"
	"time"

	"github.com/ramonfullstack/go-resilient-gateway/internal/httpx"
)

// HeaderKey is the request header that carries the client's key.
const HeaderKey = "Idempotency-Key"

// HeaderReplayed is set on responses served from the store.
const HeaderReplayed = "Idempotent-Replayed"

// Response is a stored response.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

func (r Response) clone() Response {
	return Response{Status: r.Status, Header: r.Header.Clone(), Body: bytes.Clone(r.Body)}
}

// Outcome is the result of Store.Begin.
type Outcome int

const (
	Started  Outcome = iota // first time: run the request
	Replay                  // done before: replay the stored response
	InFlight                // the first request is still running
	Mismatch                // the key was used with a different request
	Full                    // the store is at capacity
)

// Store is an in-memory store with a TTL per key. It is bounded by
// maxKeys; when full it refuses new keys rather than silently dropping
// the guarantee. A multi-instance deployment needs a shared store
// (for example Redis with SET NX) behind the same interface.
type Store struct {
	mu      sync.Mutex
	ttl     time.Duration
	maxKeys int
	now     func() time.Time
	entries map[string]*entry
}

type entry struct {
	fingerprint string
	done        bool
	resp        Response
	expires     time.Time
}

// NewStore returns a store. now may be nil.
func NewStore(ttl time.Duration, maxKeys int, now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	return &Store{ttl: ttl, maxKeys: maxKeys, now: now, entries: make(map[string]*entry)}
}

// Begin claims key for a request with this fingerprint.
func (s *Store) Begin(key, fingerprint string) (Outcome, Response) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	if e, ok := s.entries[key]; ok {
		if now.Before(e.expires) {
			switch {
			case e.fingerprint != fingerprint:
				return Mismatch, Response{}
			case !e.done:
				return InFlight, Response{}
			default:
				return Replay, e.resp.clone()
			}
		}
		delete(s.entries, key)
	}
	if len(s.entries) >= s.maxKeys {
		s.sweep(now)
		if len(s.entries) >= s.maxKeys {
			return Full, Response{}
		}
	}
	s.entries[key] = &entry{fingerprint: fingerprint, expires: now.Add(s.ttl)}
	return Started, Response{}
}

// Complete stores the response for a key claimed with Begin.
func (s *Store) Complete(key, fingerprint string, resp Response) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[key]; ok && !e.done && e.fingerprint == fingerprint {
		e.done = true
		e.resp = resp.clone()
		e.expires = s.now().Add(s.ttl)
	}
}

// Abort releases a claimed key so the client can retry it.
func (s *Store) Abort(key, fingerprint string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[key]; ok && !e.done && e.fingerprint == fingerprint {
		delete(s.entries, key)
	}
}

// Len returns the number of keys held, expired ones included.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

func (s *Store) sweep(now time.Time) {
	for k, e := range s.entries {
		if !now.Before(e.expires) {
			delete(s.entries, k)
		}
	}
}

// Options configures Middleware.
type Options struct {
	Store        *Store
	MaxBodyBytes int64
	OnReplay     func(*http.Request) // may be nil
}

// Middleware applies idempotency to POST and PATCH requests that carry an
// Idempotency-Key. Other requests pass through untouched.
//
// Keys are scoped by method and path. Responses with status 5xx, 408 or
// 429 are not stored: they describe a transient failure, and storing them
// would turn one bad moment into a permanent answer for that key.
func Middleware(o Options) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get(HeaderKey)
			if key == "" || (r.Method != http.MethodPost && r.Method != http.MethodPatch) {
				next.ServeHTTP(w, r)
				return
			}
			if !validKey(key) {
				httpx.WriteError(w, http.StatusBadRequest, "invalid Idempotency-Key: use 1-255 visible ASCII characters")
				return
			}
			body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, o.MaxBodyBytes))
			if err != nil {
				var tooLarge *http.MaxBytesError
				if errors.As(err, &tooLarge) {
					httpx.WriteError(w, http.StatusRequestEntityTooLarge, "request body too large")
					return
				}
				httpx.WriteError(w, http.StatusBadRequest, "could not read request body")
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))

			scoped := r.Method + " " + r.URL.Path + " " + key
			fp := fingerprint(r.Method, r.URL.RequestURI(), body)

			outcome, stored := o.Store.Begin(scoped, fp)
			switch outcome {
			case Replay:
				if o.OnReplay != nil {
					o.OnReplay(r)
				}
				w.Header().Set(HeaderReplayed, "true")
				write(w, stored)
			case InFlight:
				w.Header().Set("Retry-After", "1")
				httpx.WriteError(w, http.StatusConflict, "a request with this Idempotency-Key is still in progress")
			case Mismatch:
				httpx.WriteError(w, http.StatusUnprocessableEntity, "this Idempotency-Key was already used with a different request")
			case Full:
				httpx.WriteError(w, http.StatusServiceUnavailable, "idempotency store is full, try again later")
			case Started:
				completed := false
				// Release the key if the handler panics or the response is
				// not cacheable, so the client can retry.
				defer func() {
					if !completed {
						o.Store.Abort(scoped, fp)
					}
				}()
				rec := &recorder{header: make(http.Header)}
				next.ServeHTTP(rec, r)
				if rec.status == 0 && rec.body.Len() == 0 {
					// Nothing was written (the client went away): store
					// nothing and release the key.
					return
				}
				resp := rec.response()
				if cacheable(resp.Status) {
					o.Store.Complete(scoped, fp, resp)
					completed = true
				}
				write(w, resp)
			}
		})
	}
}

func cacheable(status int) bool {
	return status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests
}

func validKey(k string) bool {
	if len(k) > 255 {
		return false
	}
	for i := 0; i < len(k); i++ {
		if k[i] < 0x21 || k[i] > 0x7e {
			return false
		}
	}
	return true
}

func fingerprint(method, uri string, body []byte) string {
	h := sha256.New()
	h.Write([]byte(method))
	h.Write([]byte{0})
	h.Write([]byte(uri))
	h.Write([]byte{0})
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

func write(w http.ResponseWriter, resp Response) {
	maps.Copy(w.Header(), resp.Header.Clone())
	w.WriteHeader(resp.Status)
	_, _ = w.Write(resp.Body)
}

// recorder buffers a response so it can be stored before being sent.
type recorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(b)
}

func (r *recorder) response() Response {
	status := r.status
	if status == 0 {
		status = http.StatusOK
	}
	return Response{Status: status, Header: r.header.Clone(), Body: bytes.Clone(r.body.Bytes())}
}
