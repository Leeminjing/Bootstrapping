package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"os"

	"go.temporal.io/sdk/client"
)

func openTemporal(ctx context.Context, cfg temporalConfig) (client.Client, error) {
	if cfg.Address == "" || cfg.Namespace == "" {
		return nil, errors.New("temporal.address and temporal.namespace are required")
	}
	if (cfg.ClientCertFile == "") != (cfg.ClientKeyFile == "") {
		return nil, errors.New("temporal client certificate and key must be provided together")
	}
	options := client.Options{HostPort: cfg.Address, Namespace: cfg.Namespace}
	if cfg.TLSServerName != "" || cfg.TLSCAFile != "" || cfg.ClientCertFile != "" {
		tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.TLSServerName}
		if tlsConfig.ServerName == "" {
			tlsConfig.ServerName, _, _ = net.SplitHostPort(cfg.Address)
		}
		if cfg.TLSCAFile != "" {
			content, err := os.ReadFile(cfg.TLSCAFile)
			if err != nil {
				return nil, err
			}
			tlsConfig.RootCAs = x509.NewCertPool()
			if !tlsConfig.RootCAs.AppendCertsFromPEM(content) {
				return nil, errors.New("temporal.tls_ca_file has no valid certificate")
			}
		}
		if cfg.ClientCertFile != "" {
			certificate, err := tls.LoadX509KeyPair(cfg.ClientCertFile, cfg.ClientKeyFile)
			if err != nil {
				return nil, err
			}
			tlsConfig.Certificates = []tls.Certificate{certificate}
		}
		options.ConnectionOptions.TLS = tlsConfig
	}
	return client.DialContext(ctx, options)
}
