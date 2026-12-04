// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
)

var conninfoField = regexp.MustCompile(`^\s*([^\s=]+)\s*=\s*('(?:\\.|[^'\\])*'|(?:\\.|[^\s\\])*)`)
var serviceKey = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

func libpqSettings(dsn string) (map[string]string, error) {
	settings := map[string]string{}
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return nil, errors.New("invalid PostgreSQL URL for native backup tooling")
		}
		var hosts, ports []string
		if u.Host != "" {
			for _, endpoint := range strings.Split(u.Host, ",") {
				host, port, err := net.SplitHostPort(endpoint)
				if err != nil {
					host = strings.Trim(endpoint, "[]")
				}
				hosts, ports = append(hosts, host), append(ports, port)
			}
			settings["host"], settings["port"] = strings.Join(hosts, ","), strings.Join(ports, ",")
		}
		if u.User != nil {
			settings["user"] = u.User.Username()
			if password, ok := u.User.Password(); ok {
				settings["password"] = password
			}
		}
		if database := strings.TrimPrefix(u.Path, "/"); database != "" {
			settings["dbname"] = database
		}
		for key, values := range u.Query() {
			settings[key] = values[len(values)-1]
		}
	} else {
		for rest := strings.TrimSpace(dsn); rest != ""; {
			field := conninfoField.FindStringSubmatch(rest)
			if len(field) != 3 {
				return nil, errors.New("invalid PostgreSQL connection setting for native backup tooling")
			}
			value := field[2]
			if strings.HasPrefix(value, "'") {
				if len(value) < 2 || !strings.HasSuffix(value, "'") {
					return nil, errors.New("invalid PostgreSQL quoted connection value")
				}
				value = value[1 : len(value)-1]
			}
			var unescaped strings.Builder
			for i := 0; i < len(value); i++ {
				if value[i] == '\\' {
					i++
				}
				if i < len(value) {
					unescaped.WriteByte(value[i])
				}
			}
			settings[field[1]] = unescaped.String()
			rest = strings.TrimSpace(rest[len(field[0]):])
		}
	}
	if database, ok := settings["database"]; ok {
		settings["dbname"] = database
		delete(settings, "database")
	}
	for key := range settings {
		if strings.HasPrefix(key, "pool_") || key == "statement_cache_capacity" ||
			key == "description_cache_capacity" || key == "default_query_exec_mode" {
			delete(settings, key)
		}
	}
	return settings, nil
}

func runNative(ctx context.Context, dsn, program string, stdin io.Reader, stdout io.Writer, args ...string) (runErr error) {
	settings, err := libpqSettings(dsn)
	if err != nil {
		return err
	}
	env := os.Environ()
	for setting, variable := range map[string]string{"password": "PGPASSWORD", "sslpassword": "PGSSLPASSWORD"} {
		if value, ok := settings[setting]; ok {
			env = append(env, variable+"="+value)
			delete(settings, setting)
		}
	}
	var service strings.Builder
	service.WriteString("[mantis_snapshot]\n")
	for _, key := range slices.Sorted(maps.Keys(settings)) {
		value := settings[key]
		if !serviceKey.MatchString(key) || strings.ContainsAny(value, "\r\n\x00") {
			return errors.New("invalid PostgreSQL service setting for native backup tooling")
		}
		fmt.Fprintf(&service, "%s=%s\n", key, value)
	}
	file, err := os.CreateTemp("", "mantis-pg-service-")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.Remove(file.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			runErr = errors.Join(runErr, errors.New("could not remove the temporary PostgreSQL service file"))
		}
	}()
	_, writeErr := io.WriteString(file, service.String())
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, program, append([]string{"--no-password", "--dbname=service=mantis_snapshot"}, args...)...)
	cmd.Env = append(env, "PGSERVICEFILE="+file.Name())
	cmd.Stdin, cmd.Stdout = stdin, stdout
	// libpq errors may include connection details. Return the failing tool and
	// exit status without writing its raw diagnostics or credentials to logs.
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s failed: %w", program, err)
	}
	return nil
}
