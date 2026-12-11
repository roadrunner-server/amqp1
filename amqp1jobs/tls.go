package amqp1jobs

import (
	"crypto/tls"
	"crypto/x509"
	"os"

	"github.com/roadrunner-server/errors"
)

func initTLS(cfg *TLS, tlsCfg *tls.Config) error {
	const op = errors.Op("amqp1_init_tls")

	if cfg.InsecureSkipVerify {
		tlsCfg.InsecureSkipVerify = true
	}

	if cfg.Cert != "" && cfg.Key != "" {
		cert, err := tls.LoadX509KeyPair(cfg.Cert, cfg.Key)
		if err != nil {
			return errors.E(op, err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	if cfg.RootCA != "" {
		certPool, err := x509.SystemCertPool()
		if err != nil {
			return errors.E(op, err)
		}
		if certPool == nil {
			certPool = x509.NewCertPool()
		}

		rca, err := os.ReadFile(cfg.RootCA)
		if err != nil {
			return errors.E(op, err)
		}

		if !certPool.AppendCertsFromPEM(rca) {
			return errors.E(op, errors.Str("could not append certs from root_ca PEM"))
		}
		tlsCfg.RootCAs = certPool
	}

	return nil
}
