package seal

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
)

const secret = `{"apiVersion":"v1","kind":"Secret","metadata":{"namespace":"shop","name":"db","resourceVersion":"7",` +
	`"annotations":{"kubectl.kubernetes.io/last-applied-configuration":"{\"data\":{\"password\":\"aHVudGVyMg==\"}}"}},` +
	`"data":{"password":"aHVudGVyMg=="}}`

func TestSealOpen(t *testing.T) {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	stub, sealed, err := Seal([]byte(secret), []age.Recipient{id.Recipient()})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"apiVersion":"v1","kind":"Secret","metadata":{"namespace":"shop","name":"db","resourceVersion":"7"}}`; string(stub) != want {
		t.Errorf("stub = %s\nwant %s", stub, want)
	}
	if strings.Contains(string(sealed), "aHVudGVyMg") {
		t.Fatal("the sealed object holds the password in clear")
	}
	plain, err := Open(sealed, []age.Identity{id})
	if err != nil || string(plain) != secret {
		t.Errorf("Open = %s, %v", plain, err)
	}
	other, _ := age.GenerateX25519Identity()
	if _, err := Open(sealed, []age.Identity{other}); err == nil {
		t.Error("another key must not open it")
	}
}

func TestGenerate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backreel.key")
	pub, err := Generate(path, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("key file mode = %v, %v; want 0600", info.Mode().Perm(), err)
	}
	recipients, err := ParseRecipients([]string{pub})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := LoadIdentities(path)
	if err != nil {
		t.Fatal(err)
	}
	_, sealed, err := Seal([]byte(secret), recipients)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(sealed, ids); err != nil {
		t.Errorf("the generated pair does not match: %v", err)
	}
	if _, err := Generate(path, time.Now()); err == nil {
		t.Error("Generate must not overwrite a key")
	}
}
