// Generate a disposable, isolated development PKI. Never replace keys on rerun.
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}

var dir = flag.String("dir", ".local", "new directory for disposable certificates")

func write(path string, data []byte) { must(os.WriteFile(filepath.Join(*dir, path), data, 0600)) }
func main() {
	workflows := flag.Bool("workflows", false, "use the workflow identities and contracts")
	flag.Parse()
	path := "config/access.example.json"
	names := []string{"server", "worker", "producer", "operator", "monitor"}
	if *workflows {
		path = "config/workflows.json"
		names = []string{"server", "scheduler", "backup", "pv", "mail", "export", "erasure", "chat", "world-4", "operator", "monitor"}
	}
	acl, e := os.ReadFile(path)
	must(e)
	must(os.Mkdir(*dir, 0700))
	pub, priv, e := ed25519.GenerateKey(rand.Reader)
	must(e)
	now := time.Now().Add(-time.Minute)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Local queue tests"}, NotBefore: now, NotAfter: now.AddDate(0, 3, 0), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, e := x509.CreateCertificate(rand.Reader, ca, ca, pub, priv)
	must(e)
	ca, e = x509.ParseCertificate(der)
	must(e)
	for i, name := range names {
		must(os.Mkdir(filepath.Join(*dir, name), 0700))
		write(name+"/ca.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
		p, k, e := ed25519.GenerateKey(rand.Reader)
		must(e)
		cert := &x509.Certificate{SerialNumber: big.NewInt(int64(i + 2)), NotBefore: now, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature}
		file := "client"
		if name == "server" {
			file = "server"
			cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			cert.DNSNames = []string{"localhost", "queue"}
			cert.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
			key := make([]byte, 32)
			rand.Read(key)
			write("server/data.key", key)
			write("server/access.json", acl)
		} else {
			cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
			cert.URIs = []*url.URL{{Scheme: "spiffe", Host: "local", Path: "/" + name}}
		}
		d, e := x509.CreateCertificate(rand.Reader, cert, ca, p, priv)
		must(e)
		raw, e := x509.MarshalPKCS8PrivateKey(k)
		must(e)
		write(name+"/"+file+".key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw}))
		write(name+"/"+file+".crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: d}))
	}
}
