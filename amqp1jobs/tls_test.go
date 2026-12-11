package amqp1jobs

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func writeTestKeyPair(t *testing.T, dir, prefix string) (certPath, keyPath string) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:         true,
	}

	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)

	keyDER, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)

	certPath = filepath.Join(dir, prefix+"-cert.pem")
	keyPath = filepath.Join(dir, prefix+"-key.pem")

	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))

	return certPath, keyPath
}

func TestBuildTLSConfig(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeTestKeyPair(t, dir, "client")
	caPath, _ := writeTestKeyPair(t, dir, "ca")
	badPEM := filepath.Join(dir, "bad.pem")
	require.NoError(t, os.WriteFile(badPEM, []byte("not pem"), 0o600))

	tests := []struct {
		name           string
		cfg            *TLS
		isTLS          bool
		amqpHostName   string
		urlHost        string
		wantNil        bool
		wantErr        string
		wantServerName string
		wantCerts      int
		wantRootCAs    bool
		wantInsecure   bool
	}{
		{
			name:    "plain amqp without tls block returns nil",
			cfg:     nil,
			isTLS:   false,
			urlHost: "broker.local",
			wantNil: true,
		},
		{
			name:           "amqps with overridden amqp hostname keeps dial host as SNI",
			cfg:            nil,
			isTLS:          true,
			amqpHostName:   "vhost:/",
			urlHost:        "rmq.internal",
			wantServerName: "rmq.internal",
		},
		{
			name: "root_ca only without client keypair succeeds",
			cfg: &TLS{
				RootCA: caPath,
			},
			isTLS:       true,
			urlHost:     "artemis.internal",
			wantRootCAs: true,
			wantCerts:   0,
		},
		{
			name: "mtls with explicit server_name override",
			cfg: &TLS{
				RootCA:             caPath,
				Cert:               certPath,
				Key:                keyPath,
				ServerName:         "custom.sni",
				InsecureSkipVerify: true,
			},
			isTLS:          true,
			amqpHostName:   "vhost:prod",
			urlHost:        "rmq.internal",
			wantServerName: "custom.sni",
			wantCerts:      1,
			wantRootCAs:    true,
			wantInsecure:   true,
		},
		{
			name:    "invalid root_ca PEM returns error",
			cfg:     &TLS{RootCA: badPEM},
			isTLS:   true,
			wantErr: "could not append certs from root_ca PEM",
		},
		{
			name:    "invalid keypair returns error",
			cfg:     &TLS{Cert: badPEM, Key: badPEM},
			isTLS:   true,
			wantErr: "failed to find any PEM data",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tlsCfg, err := buildTLSConfig(tc.cfg, tc.isTLS, tc.amqpHostName, tc.urlHost)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.wantNil {
				require.Nil(t, tlsCfg)
				return
			}
			require.NotNil(t, tlsCfg)
			require.Equal(t, uint16(tls.VersionTLS12), tlsCfg.MinVersion)
			require.Equal(t, tc.wantServerName, tlsCfg.ServerName)
			require.Len(t, tlsCfg.Certificates, tc.wantCerts)
			if tc.wantRootCAs {
				require.NotNil(t, tlsCfg.RootCAs)
			}
			require.Equal(t, tc.wantInsecure, tlsCfg.InsecureSkipVerify)
		})
	}
}
