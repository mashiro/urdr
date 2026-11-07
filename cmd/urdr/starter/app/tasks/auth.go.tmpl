package tasks

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/mashiro/urdr"
)

// Authenticate is HTTP middleware letting in a request whose Authorization
// header carries one of the users' tokens ("Bearer <token>"), as that user
// (urdr.ActorFrom), and answering 401 otherwise, which Connect clients see
// as Unauthenticated. users maps each user to their token. Replace it with
// your identity provider's check, e.g. of an OIDC ID token.
func Authenticate(users map[string]string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			user := ""
			for name, want := range users {
				if ok && want != "" && subtle.ConstantTimeCompare([]byte(token), []byte(want)) == 1 {
					user = name
				}
			}
			if user == "" {
				w.Header().Set("WWW-Authenticate", "Bearer")
				http.Error(w, "unauthenticated", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r.WithContext(urdr.WithActor(r.Context(), user)))
		})
	}
}
