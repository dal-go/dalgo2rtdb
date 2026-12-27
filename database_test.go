package dalgo2rtdb

import "testing"

func TestEndpointConfiguration(t *testing.T) {
	tests := []struct {
		name     string
		database string
		host     string
		endpoint string
		emulator string
	}{
		{
			name:     "production",
			database: "https://example.europe-west1.firebasedatabase.app/",
			endpoint: "https://example.europe-west1.firebasedatabase.app",
		},
		{
			name:     "environment emulator",
			database: "https://example.firebaseio.com",
			host:     "127.0.0.1:19121",
			endpoint: "localhost:19121?ns=example",
			emulator: "127.0.0.1:19121",
		},
		{
			name:     "explicit emulator takes precedence",
			database: "[::1]:19121/?ns=demo-instance",
			host:     "localhost:9000",
			endpoint: "localhost:19121?ns=demo-instance",
			emulator: "[::1]:19121",
		},
		{name: "unknown domain", database: "https://example.org"},
		{name: "invalid scheme", database: "http://example.firebaseio.com"},
		{name: "credentials", database: "https://secrets@example.firebaseio.com"},
		{name: "invalid emulator port", database: "localhost:87777/?ns=demo-instance"},
		{name: "emulator without namespace", database: "localhost:19121"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			endpoint, emulator, err := endpointFor(test.database, test.host)
			if test.endpoint == "" {
				expectIs(t, err, ErrInvalidConfig)
				return
			}
			must(t, err)
			if endpoint != test.endpoint || emulator != test.emulator {
				t.Fatalf("got endpoint %q with emulator %q", endpoint, emulator)
			}
		})
	}
}
