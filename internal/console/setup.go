package console

import (
	"errors"
	"fmt"
	"os"
	"strings"
)

// ErrCertKeyMismatch marks a cert/key pair set inconsistently.
var ErrCertKeyMismatch = errors.New("-console-cert and -console-key must be set together")

// ErrAuthWithoutPassword marks a -console-user without a password.
var ErrAuthWithoutPassword = errors.New(
	"console basic auth is enabled but no password was provided " +
		"(set -console-password-file or CONSOLE_PASSWORD)",
)

// ReadPassword loads the console password from a file (first line, trailing
// newline/CRLF stripped) or, when file is empty, from CONSOLE_PASSWORD.
func ReadPassword(file string) (string, error) {
	if file == "" {
		return os.Getenv("CONSOLE_PASSWORD"), nil
	}

	data, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("read console password file %s: %w", file, err)
	}

	first, _, _ := strings.Cut(string(data), "\n")

	return strings.TrimSuffix(first, "\r"), nil
}

// Security resolves the console auth + TLS options from the given values.
// The password is read from passwordFile (first line) or, when empty, from the
// CONSOLE_PASSWORD env var, so the secret never sits in argv. It returns the
// auth config and the cert/key; the caller decides how to fail.
func Security(user, passwordFile, cert, key string) (*BasicAuthConfig, string, string, error) {
	if (cert == "" && key != "") || (cert != "" && key == "") {
		return nil, "", "", ErrCertKeyMismatch
	}

	if user == "" {
		return nil, cert, key, nil
	}

	password, err := ReadPassword(passwordFile)
	if err != nil {
		return nil, "", "", err
	}

	if password == "" {
		return nil, "", "", ErrAuthWithoutPassword
	}

	return &BasicAuthConfig{Username: user, Password: password}, cert, key, nil
}
