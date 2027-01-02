package http

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	stdhttp "net/http"
	"os"
	"strings"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
)

type tlsOpts struct {
	insecureSkipVerify    bool
	hasInsecureSkipVerify bool
	caFile                string
	caPEM                 string
	certFile              string
	keyFile               string
	certPEM               string
	keyPEM                string
	clientCAFile          string
	clientCAPEM           string
	clientAuth            string
	serverName            string
	minVersion            string
}

func readNodeFile(node *runtime.Node, path string) ([]byte, error) {
	if node != nil && node.VFS() != nil {
		data, _, err := node.VFS().ReadFile(path)
		return data, err
	}
	return os.ReadFile(path)
}

func parseTLSOpts(s *moelua.State, val moelua.Value) (*tlsOpts, error) {
	if val.IsNil() {
		return nil, nil
	}
	if !val.IsTable() {
		return nil, errors.New("tls option must be a table")
	}
	tbl := s.TableOf(val)
	o := &tlsOpts{}
	var err error
	if v := tbl.GetString("insecure_skip_verify"); !v.IsNil() {
		if !v.IsBool() {
			return nil, errors.New(`field "insecure_skip_verify" must be a boolean`)
		}
		o.insecureSkipVerify = v.IsTrue()
		o.hasInsecureSkipVerify = true
	}
	if o.caFile, err = optStringField(s, tbl, "ca_file"); err != nil {
		return nil, err
	}
	if o.caPEM, err = optStringField(s, tbl, "ca_pem"); err != nil {
		return nil, err
	}
	if o.certFile, err = optStringField(s, tbl, "cert_file"); err != nil {
		return nil, err
	}
	if o.keyFile, err = optStringField(s, tbl, "key_file"); err != nil {
		return nil, err
	}
	if o.certPEM, err = optStringField(s, tbl, "cert_pem"); err != nil {
		return nil, err
	}
	if o.keyPEM, err = optStringField(s, tbl, "key_pem"); err != nil {
		return nil, err
	}
	if o.clientCAFile, err = optStringField(s, tbl, "client_ca_file"); err != nil {
		return nil, err
	}
	if o.clientCAPEM, err = optStringField(s, tbl, "client_ca_pem"); err != nil {
		return nil, err
	}
	if o.clientAuth, err = optStringField(s, tbl, "client_auth"); err != nil {
		return nil, err
	}
	if o.serverName, err = optStringField(s, tbl, "server_name"); err != nil {
		return nil, err
	}
	if o.minVersion, err = optStringField(s, tbl, "min_version"); err != nil {
		return nil, err
	}
	return o, nil
}

func parseMinTLSVersion(v string) (uint16, error) {
	switch strings.TrimSpace(v) {
	case "", "1.2", "tls1.2", "TLS1.2":
		return tls.VersionTLS12, nil
	case "1.3", "tls1.3", "TLS1.3":
		return tls.VersionTLS13, nil
	default:
		return 0, fmt.Errorf("unsupported tls min_version %q (expected \"1.2\" or \"1.3\")", v)
	}
}

func loadKeyPair(node *runtime.Node, certFile, keyFile, certPEM, keyPEM string) (tls.Certificate, bool, error) {
	if certPEM != "" || keyPEM != "" {
		if certPEM == "" || keyPEM == "" {
			return tls.Certificate{}, false, errors.New("both cert_pem and key_pem are required")
		}
		cert, err := tls.X509KeyPair([]byte(certPEM), []byte(keyPEM))
		return cert, true, err
	}
	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return tls.Certificate{}, false, errors.New("both cert_file and key_file are required")
		}
		cb, err := readNodeFile(node, certFile)
		if err != nil {
			return tls.Certificate{}, false, fmt.Errorf("read cert_file: %w", err)
		}
		kb, err := readNodeFile(node, keyFile)
		if err != nil {
			return tls.Certificate{}, false, fmt.Errorf("read key_file: %w", err)
		}
		cert, err := tls.X509KeyPair(cb, kb)
		return cert, true, err
	}
	return tls.Certificate{}, false, nil
}

func appendCertPool(pool *x509.CertPool, node *runtime.Node, caFile, caPEM string) error {
	if caFile != "" {
		pemBytes, err := readNodeFile(node, caFile)
		if err != nil {
			return fmt.Errorf("read ca_file: %w", err)
		}
		if !pool.AppendCertsFromPEM(pemBytes) {
			return fmt.Errorf("no valid PEM certificates in %q", caFile)
		}
	}
	if caPEM != "" {
		if !pool.AppendCertsFromPEM([]byte(caPEM)) {
			return errors.New("no valid PEM certificates in ca_pem")
		}
	}
	return nil
}

func buildClientTLSConfig(base *tls.Config, node *runtime.Node, o *tlsOpts) (*tls.Config, error) {
	var cfg *tls.Config
	if base != nil {
		cfg = base.Clone()
	} else {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if o == nil {
		return cfg, nil
	}
	if o.minVersion != "" {
		mv, err := parseMinTLSVersion(o.minVersion)
		if err != nil {
			return nil, err
		}
		cfg.MinVersion = mv
	}
	if o.hasInsecureSkipVerify {
		cfg.InsecureSkipVerify = o.insecureSkipVerify
	}
	if o.serverName != "" {
		cfg.ServerName = o.serverName
	}
	if o.caFile != "" || o.caPEM != "" {
		var pool *x509.CertPool
		if cfg.RootCAs != nil {
			pool = cfg.RootCAs.Clone()
		} else {
			if sysPool, err := x509.SystemCertPool(); err == nil && sysPool != nil {
				pool = sysPool
			} else {
				pool = x509.NewCertPool()
			}
		}
		if err := appendCertPool(pool, node, o.caFile, o.caPEM); err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	cert, hasCert, err := loadKeyPair(node, o.certFile, o.keyFile, o.certPEM, o.keyPEM)
	if err != nil {
		return nil, err
	}
	if hasCert {
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func buildServerTLSConfig(base *tls.Config, node *runtime.Node, o *tlsOpts) (*tls.Config, error) {
	var cfg *tls.Config
	if base != nil {
		cfg = base.Clone()
	} else {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if o != nil {
		if o.minVersion != "" {
			mv, err := parseMinTLSVersion(o.minVersion)
			if err != nil {
				return nil, err
			}
			cfg.MinVersion = mv
		}
		cert, hasCert, err := loadKeyPair(node, o.certFile, o.keyFile, o.certPEM, o.keyPEM)
		if err != nil {
			return nil, err
		}
		if hasCert {
			cfg.Certificates = []tls.Certificate{cert}
		}
		hasClientCAOverride := o.clientCAFile != "" || o.clientCAPEM != ""
		if hasClientCAOverride {
			pool := x509.NewCertPool()
			if err := appendCertPool(pool, node, o.clientCAFile, o.clientCAPEM); err != nil {
				return nil, err
			}
			cfg.ClientCAs = pool
		}
		switch strings.ToLower(strings.TrimSpace(o.clientAuth)) {
		case "":
			if hasClientCAOverride {
				cfg.ClientAuth = tls.RequireAndVerifyClientCert
			}
		case "none":
			cfg.ClientAuth = tls.NoClientCert
		case "request":
			cfg.ClientAuth = tls.RequestClientCert
		case "require":
			cfg.ClientAuth = tls.RequireAnyClientCert
		case "verify_if_given":
			cfg.ClientAuth = tls.VerifyClientCertIfGiven
		case "verify", "require_and_verify":
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
		default:
			return nil, fmt.Errorf("invalid tls client_auth %q", o.clientAuth)
		}
	}
	if len(cfg.Certificates) == 0 && cfg.GetCertificate == nil && cfg.GetConfigForClient == nil {
		return nil, errors.New("tls server requires cert_file/key_file or cert_pem/key_pem")
	}
	if len(cfg.NextProtos) == 0 {
		cfg.NextProtos = []string{"h2", "http/1.1"}
	}
	return cfg, nil
}

// Lua table reading / encoding helpers shared across client, server, and websocket.

func optStringField(s *moelua.State, tbl *moelua.Table, key string) (string, error) {
	v := tbl.GetString(key)
	if v.IsNil() {
		return "", nil
	}
	if !v.IsString() {
		return "", fmt.Errorf("field %q must be a string", key)
	}
	str, _ := s.ToString(v)
	return str, nil
}

func optBoolField(tbl *moelua.Table, key string, def bool) (bool, error) {
	v := tbl.GetString(key)
	if v.IsNil() {
		return def, nil
	}
	if !v.IsBool() {
		return false, fmt.Errorf("field %q must be a boolean", key)
	}
	return v.IsTrue(), nil
}

func optInt64Field(tbl *moelua.Table, key string, def int64) (int64, bool, error) {
	v := tbl.GetString(key)
	if v.IsNil() {
		return def, false, nil
	}
	if v.IsInt() {
		return v.Int(), true, nil
	}
	if v.IsFloat() {
		f := v.Float()
		if f == float64(int64(f)) {
			return int64(f), true, nil
		}
	}
	return 0, false, fmt.Errorf("field %q must be an integer", key)
}

func parseStringSlice(s *moelua.State, val moelua.Value, fieldName string) ([]string, error) {
	if val.IsNil() {
		return nil, nil
	}
	if !val.IsTable() {
		return nil, fmt.Errorf("field %q must be an array of strings", fieldName)
	}
	tbl := s.TableOf(val)
	n := tbl.Len()
	out := make([]string, 0, n)
	for i := int64(1); i <= int64(n); i++ {
		elem := tbl.GetInt(i)
		if !elem.IsString() {
			return nil, fmt.Errorf("field %q[%d] must be a string", fieldName, i)
		}
		str, _ := s.ToString(elem)
		out = append(out, str)
	}
	return out, nil
}

func parseHeadersTable(s *moelua.State, val moelua.Value) (stdhttp.Header, error) {
	if val.IsNil() {
		return nil, nil
	}
	if !val.IsTable() {
		return nil, errors.New("headers must be a table")
	}
	tbl := s.TableOf(val)
	hdrs := make(stdhttp.Header)
	key := moelua.Nil()
	for {
		nk, nv, ok, err := tbl.Next(key)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		key = nk
		if !nk.IsString() {
			return nil, errors.New("header name must be a string")
		}
		name, _ := s.ToString(nk)
		if name == "" {
			continue
		}
		switch {
		case nv.IsString() || nv.IsNumber():
			hdrs.Add(name, s.FormatValue(nv))
		case nv.IsTable():
			arr := s.TableOf(nv)
			n := arr.Len()
			for i := int64(1); i <= int64(n); i++ {
				elem := arr.GetInt(i)
				if elem.IsString() || elem.IsNumber() {
					hdrs.Add(name, s.FormatValue(elem))
				} else {
					return nil, fmt.Errorf("header %q[%d] must be a string", name, i)
				}
			}
		default:
			return nil, fmt.Errorf("header %q value must be a string or array of strings", name)
		}
	}
	return hdrs, nil
}

func encodeHTTPHeaders(s *moelua.State, hdrs stdhttp.Header, joinRequestStyle bool) (moelua.Value, error) {
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, len(hdrs))
	if err != nil {
		return moelua.Nil(), err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return moelua.Nil(), err
	}
	for k, vals := range hdrs {
		lk := strings.ToLower(k)
		if len(vals) == 0 {
			continue
		}
		if joinRequestStyle {
			joined := strings.Join(vals, ", ")
			if lk == "cookie" {
				joined = strings.Join(vals, "; ")
			}
			sv, serr := s.NewString(joined)
			if serr != nil {
				return moelua.Nil(), serr
			}
			if err := tbl.SetString(lk, sv); err != nil {
				return moelua.Nil(), err
			}
			continue
		}
		if len(vals) == 1 {
			sv, serr := s.NewString(vals[0])
			if serr != nil {
				return moelua.Nil(), serr
			}
			if err := tbl.SetString(lk, sv); err != nil {
				return moelua.Nil(), err
			}
			continue
		}
		arr, aerr := s.NewTable(len(vals), 0)
		if aerr != nil {
			return moelua.Nil(), aerr
		}
		if err := s.PinTemp(arr.Value()); err != nil {
			return moelua.Nil(), err
		}
		for i, v := range vals {
			sv, serr := s.NewString(v)
			if serr != nil {
				return moelua.Nil(), serr
			}
			if err := arr.SetInt(int64(i+1), sv); err != nil {
				return moelua.Nil(), err
			}
		}
		if err := tbl.SetString(lk, arr.Value()); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}
