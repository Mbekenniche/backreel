// Package seal encrypts objects with age before they are written to the history, and
// decrypts them when the history is read. Only what names an object stays in clear.
package seal

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"filippo.io/age"
)

// Seal encrypts an object for the recipients and returns, with it, a stub in clear.
func Seal(obj []byte, recipients []age.Recipient) (stub json.RawMessage, sealed []byte, err error) {
	stub, err = Stub(obj)
	if err != nil {
		return nil, nil, err
	}
	var buf bytes.Buffer
	w, err := age.Encrypt(&buf, recipients...)
	if err != nil {
		return nil, nil, err
	}
	if _, err := w.Write(obj); err != nil {
		return nil, nil, err
	}
	if err := w.Close(); err != nil {
		return nil, nil, err
	}
	return stub, buf.Bytes(), nil
}

// Stub keeps of an object what names it: apiVersion, kind, namespace, name and
// resourceVersion. Labels and annotations stay out: kubectl copies the data of a Secret
// into its last-applied-configuration annotation.
func Stub(obj []byte) (json.RawMessage, error) {
	var o struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Metadata   struct {
			Namespace       string `json:"namespace,omitempty"`
			Name            string `json:"name"`
			ResourceVersion string `json:"resourceVersion,omitempty"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(obj, &o); err != nil {
		return nil, err
	}
	return json.Marshal(o)
}

// Open decrypts an object sealed for one of the identities.
func Open(sealed []byte, identities []age.Identity) ([]byte, error) {
	r, err := age.Decrypt(bytes.NewReader(sealed), identities...)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(r)
}

// ParseRecipients reads public keys written as age1….
func ParseRecipients(keys []string) ([]age.Recipient, error) {
	var out []age.Recipient
	for _, k := range keys {
		r, err := age.ParseX25519Recipient(k)
		if err != nil {
			return nil, fmt.Errorf("recipient %q: %w", k, err)
		}
		out = append(out, r)
	}
	return out, nil
}

// LoadIdentities reads a key file written by backreel keygen or age-keygen.
func LoadIdentities(path string) ([]age.Identity, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return age.ParseIdentities(f)
}

// Generate creates a key pair and writes the private key to a new file that only its
// owner can read. It returns the public key, to give to backreel record.
func Generate(path string, now time.Time) (string, error) {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		return "", err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	pub := id.Recipient().String()
	_, err = fmt.Fprintf(f, "# created: %s\n# public key: %s\n%s\n", now.Format(time.RFC3339), pub, id)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return pub, err
}
