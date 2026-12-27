package admin

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"golang.org/x/crypto/bcrypt"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// Auth is how an admin server authenticates the requests it serves,
// Standalone's (WithAuth) or an application's (Authenticate): BasicAuth or
// AuthFunc. The zero Auth authenticates nothing, and WithAuth and
// Authenticate panic on it.
type Auth struct {
	// authenticate returns who a request comes from, or answers the
	// request itself and returns false.
	authenticate func(w http.ResponseWriter, r *http.Request) (User, bool)
}

// User is who an authenticated request comes from: Name is who acts in
// what they do, and Operator whether they may change the application;
// the others only read.
type User struct {
	Name     string
	Operator bool
}

// AuthFunc authenticates with the function, for an application that signs
// its users in itself, such as a web framework the admin server is
// mounted in: it returns who the request comes from, or answers the
// request itself (sending the browser to sign in, say) and returns false.
// A user it returns with no name is refused with Unauthenticated. It
// panics on a nil function.
func AuthFunc(authenticate func(w http.ResponseWriter, r *http.Request) (User, bool)) Auth {
	if authenticate == nil {
		panic("admin: AuthFunc given nil")
	}
	return Auth{authenticate: func(w http.ResponseWriter, r *http.Request) (User, bool) {
		u, ok := authenticate(w, r)
		if ok && u.Name == "" {
			refuse(w, r, connect.Errorf(connect.CodeUnauthenticated, "the admin server's AuthFunc named no user"))
			return User{}, false
		}
		return u, ok
	}}
}

// rpcErrors writes an error in the protocol of the RPC it answers.
var rpcErrors = connecthttp.NewErrorWriter()

// isRPC reports whether the request is an RPC, in a protocol rpcErrors
// writes: a GET is a page unless it is a Connect GET, which has an
// encoding.
func isRPC(r *http.Request) bool {
	return rpcErrors.IsSupported(r) && (r.Method != http.MethodGet || r.URL.Query().Has("encoding"))
}

// refuse answers the request with the error, in the RPC's protocol or as
// plain text.
func refuse(w http.ResponseWriter, r *http.Request, err error) {
	if isRPC(r) {
		_ = rpcErrors.Write(w, r, err)
		return
	}
	status := http.StatusUnauthorized
	if connect.CodeOf(err) == connect.CodePermissionDenied {
		status = http.StatusForbidden
	}
	msg := err.Error()
	if ce := new(connect.Error); errors.As(err, &ce) {
		msg = ce.Message()
	}
	http.Error(w, msg, status)
}

type userKey struct{}

// userFrom returns who the request whose context it is comes from, when
// WithAuth authenticated it.
func userFrom(ctx context.Context) (User, bool) {
	u, ok := ctx.Value(userKey{}).(User)
	return u, ok
}

// Authenticate makes an application's admin server (urdr.AdminServer)
// serve only the requests the auth authenticates, the console's files too,
// and refuse the others, as WithAuth makes Standalone:
//
//	urdr.AdminServer("127.0.0.1:9090", urdr.AdminStreams(carts), admin.Console("/"), admin.Authenticate(auth))
//
// The user it authenticates is who acts (urdr.WithActor) in the admin
// server's interceptors and in what AdminService records, and a user who is
// not an operator is refused AdminService's changes (pausing, resuming,
// skipping, setting a handler version and unscheduling) with
// PermissionDenied; the other services the admin server serves are theirs to check (urdr.ActorFrom).
// It panics on the zero Auth.
func Authenticate(a Auth) urdr.AdminOption {
	if a.authenticate == nil {
		panic("admin: Authenticate given the zero Auth: make it with BasicAuth or AuthFunc")
	}
	return urdr.Middleware(func(next http.Handler) http.Handler { return authenticated(next, a) })
}

// authenticated serves next to the requests the auth authenticates, with
// who they come from in their context, as the actor too, and refuses the
// RPCs that change the application to a user who is not an operator.
func authenticated(next http.Handler, a Auth) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, ok := a.authenticate(w, r)
		if !ok {
			return
		}
		if !u.Operator && slices.Contains(changes, r.URL.Path) {
			refuse(w, r, connect.Errorf(connect.CodePermissionDenied, "%s may only read: they are not an operator", u.Name))
			return
		}
		ctx := urdr.WithActor(context.WithValue(r.Context(), userKey{}, u), u.Name)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// changes are the procedures that change the application: refused with
// WithReadOnly, and to a user who is not an operator.
var changes = []string{
	urdrv1connect.AdminServiceSkipFailedEventProcedure,
	urdrv1connect.AdminServicePauseReactorProcedure,
	urdrv1connect.AdminServiceResumeReactorProcedure,
	urdrv1connect.AdminServiceSetReactorHandlerVersionProcedure,
	urdrv1connect.AdminServiceCancelScheduledCommandProcedure,
	urdrv1connect.AdminServiceRebookScheduledCommandProcedure,
}

// BasicAuth authenticates with HTTP Basic authentication the users of two
// htpasswd files, the path of either "" for none: the operators may change
// the application, the viewers only read. Each line of a file is
// "name:hash" with the password hashed by bcrypt (as htpasswd -B writes
// it); a line beginning with # is a comment. The files are read once.
// Basic authentication sends the password with every request, so serve
// Standalone on a loopback address or behind a proxy that terminates TLS.
// Checking a password takes bcrypt's time, and a few at most are checked
// at once. A name no file has takes as long as the slowest hash, so hash
// every password at one cost to keep the names from showing.
func BasicAuth(operators, viewers string) (Auth, error) {
	b := &basic{
		users:    map[string]account{},
		key:      rand.Text(),
		verified: map[string][]byte{},
		checking: make(chan struct{}, 4),
	}
	for _, file := range []struct {
		path     string
		operator bool
	}{{operators, true}, {viewers, false}} {
		if file.path == "" {
			continue
		}
		if err := b.read(file.path, file.operator); err != nil {
			return Auth{}, err
		}
	}
	if len(b.users) == 0 {
		return Auth{}, errors.New("admin: BasicAuth has no user")
	}
	// A name no file has is compared with a hash as slow as the slowest
	// of theirs, so that how long the refusal takes does not tell the
	// names.
	var err error
	if b.unknown, err = bcrypt.GenerateFromPassword([]byte(rand.Text()), b.cost); err != nil {
		return Auth{}, err
	}
	return Auth{authenticate: b.authenticate}, nil
}

// basic is BasicAuth's users.
type basic struct {
	users map[string]account
	// cost is the highest cost of the users' hashes, and unknown a hash of
	// that cost for the names no file has.
	cost    int
	unknown []byte
	// checking holds a place for each password bcrypt checks, so that
	// requests with wrong passwords cannot take every CPU.
	checking chan struct{}

	// verified is, by user, the HMAC (under key, made for the process) of
	// the password last verified, so that bcrypt, slow on purpose, runs
	// once for a password and not for every request.
	key      string
	mu       sync.Mutex
	verified map[string][]byte
}

// account is a user of BasicAuth.
type account struct {
	hash     []byte
	operator bool
}

// read adds the users of the htpasswd file.
func (b *basic) read(path string, operator bool) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("admin: BasicAuth: %w", err)
	}
	for i, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, hash, ok := strings.Cut(line, ":")
		if !ok || name == "" {
			return fmt.Errorf("admin: BasicAuth: %s:%d: want name:hash", path, i+1)
		}
		cost, err := bcrypt.Cost([]byte(hash))
		if err != nil {
			return fmt.Errorf("admin: BasicAuth: %s:%d: %s's password is not hashed by bcrypt (htpasswd -B): %w", path, i+1, name, err)
		}
		b.cost = max(b.cost, cost)
		if _, ok := b.users[name]; ok {
			return fmt.Errorf("admin: BasicAuth: %s:%d: %s is named twice", path, i+1, name)
		}
		b.users[name] = account{hash: []byte(hash), operator: operator}
	}
	return nil
}

func (b *basic) authenticate(w http.ResponseWriter, r *http.Request) (User, bool) {
	name, password, ok := r.BasicAuth()
	if ok {
		if a, known := b.users[name]; !known {
			b.check(r, b.unknown, password)
		} else if b.verify(r, name, a.hash, password) {
			return User{Name: name, Operator: a.operator}, true
		}
	}
	w.Header().Set("WWW-Authenticate", `Basic realm="urdr admin", charset="UTF-8"`)
	http.Error(w, "Unauthorized", http.StatusUnauthorized)
	return User{}, false
}

// verify reports whether the password is the user's.
func (b *basic) verify(r *http.Request, name string, hash []byte, password string) bool {
	mac := hmac.New(sha256.New, []byte(b.key))
	mac.Write([]byte(password))
	sum := mac.Sum(nil)
	b.mu.Lock()
	last, ok := b.verified[name]
	b.mu.Unlock()
	if ok && subtle.ConstantTimeCompare(last, sum) == 1 {
		return true
	}
	if !b.check(r, hash, password) {
		return false
	}
	b.mu.Lock()
	b.verified[name] = sum
	b.mu.Unlock()
	return true
}

// check reports whether bcrypt finds the password matches the hash, and
// false when the request ends while it waits for its turn.
func (b *basic) check(r *http.Request, hash []byte, password string) bool {
	select {
	case b.checking <- struct{}{}:
	case <-r.Context().Done():
		return false
	}
	defer func() { <-b.checking }()
	return bcrypt.CompareHashAndPassword(hash, []byte(password)) == nil
}
