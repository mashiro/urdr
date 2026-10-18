// auth is the access token the admin server's interceptors ask for, as the
// operator entered it for this tab, and how many times it changed, so that
// what was refused before can be tried again.
const tokenKey = 'urdr-console-token';

function stored(): string {
	try {
		return sessionStorage.getItem(tokenKey) ?? '';
	} catch {
		return '';
	}
}

class Auth {
	token = $state(stored());
	changes = $state(0);

	set(value: string) {
		this.token = value;
		this.changes++;
		try {
			if (value) sessionStorage.setItem(tokenKey, value);
			else sessionStorage.removeItem(tokenKey);
		} catch {
			// Storage refused: the token is kept until the page reloads.
		}
	}
}

export const auth = new Auth();
