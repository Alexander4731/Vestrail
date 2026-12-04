package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Alexander4731/Vestrail/selfupdate"
	"golang.org/x/sys/windows"
)

type databaseConfiguration struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	User     string `json:"user"`
	Password string `json:"password"`
	DBName   string `json:"dbname"`
	SSLMode  string `json:"sslmode"`
}

type configuration struct {
	Database databaseConfiguration `json:"database"`
	SkillDir string                `json:"skill_dir"`
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8787", "HTTP listen address")
	proxy := flag.String("proxy", "127.0.0.1:8788", "Traffic recording proxy address")
	noBrowser := flag.Bool("no-browser", false, "Do not open the browser")
	migrateDB := flag.Bool("migrate-database-role", false, "Migrate a stopped portable installation to a restricted PostgreSQL role")
	flag.Parse()
	if err := run(*addr, *proxy, *noBrowser, *migrateDB); err != nil {
		fmt.Fprintln(os.Stderr, "[Vestrail]", err)
		writeStartupError(err)
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 78 {
			os.Exit(78)
		}
		os.Exit(1)
	}
}

func run(addr, proxy string, noBrowser, migrateDB bool) error {
	if err := validatePortableAddress(addr); err != nil {
		return err
	}
	if proxy != "" {
		if err := validatePortableAddress(proxy); err != nil {
			return err
		}
	}
	url := "http://" + addr
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	root := filepath.Dir(executable)
	if err := os.Chdir(root); err != nil {
		return err
	}
	canonical, err := filepath.EvalSymlinks(root)
	if err != nil {
		return err
	}
	key := sha256.Sum256([]byte(strings.ToLower(filepath.Clean(canonical))))
	name, err := windows.UTF16PtrFromString(fmt.Sprintf(`Local\VestrailPortable-%x`, key))
	if err != nil {
		return err
	}
	mutex, err := windows.CreateMutex(nil, false, name)
	if mutex != 0 {
		defer windows.CloseHandle(mutex)
	}
	if err != nil && !errors.Is(err, windows.ERROR_ALREADY_EXISTS) {
		return err
	}
	if errors.Is(err, windows.ERROR_ALREADY_EXISTS) || healthy(url) {
		if migrateDB {
			return errors.New("stop the portable launcher before migrating the database role")
		}
		fmt.Println("Vestrail already has a launcher at", root)
		if !noBrowser && healthy(url) {
			openBrowser(url)
		}
		return nil
	}
	if err := validatePortableRuntime(root); err != nil {
		return err
	}
	if !migrateDB {
		if err := validatePortablePorts(addr, proxy); err != nil {
			return err
		}
	}
	pgBin := filepath.Join(root, "runtime", "pgsql", "bin")
	node := filepath.Join(root, "runtime", "node")
	python := filepath.Join(root, "runtime", "python")
	if err := os.Setenv("PATH", strings.Join([]string{node, python, pgBin, os.Getenv("PATH")}, string(os.PathListSeparator))); err != nil {
		return err
	}
	for name, value := range map[string]string{
		"VESTRAIL_CONFIG":    filepath.Join(root, "config.json"),
		"VESTRAIL_SKILL_DIR": filepath.Join(root, "skills"),
		"CHROMIUM":           filepath.Join(root, "runtime", "chrome", "chrome.exe"),
		"PYTHONUTF8":         "1",
	} {
		if err := os.Setenv(name, value); err != nil {
			return err
		}
	}
	for _, name := range []string{"VESTRAIL_PG_DSN", "ARTEX_PG_DSN"} {
		if err := os.Unsetenv(name); err != nil {
			return err
		}
	}
	cfg, err := loadConfiguration(root)
	if err != nil {
		return err
	}
	pgData := filepath.Join(root, "data", "postgres")
	logs := filepath.Join(root, "data", "logs")
	if err := os.MkdirAll(logs, 0700); err != nil {
		return err
	}
	_, versionErr := os.Stat(filepath.Join(pgData, "PG_VERSION"))
	freshCluster := errors.Is(versionErr, os.ErrNotExist)
	if versionErr != nil && !freshCluster {
		return versionErr
	}
	if freshCluster && migrateDB {
		return errors.New("there is no existing portable PostgreSQL cluster to migrate")
	}
	provision, err := prepareDatabaseRole(root, cfg.Database, freshCluster, migrateDB)
	if err != nil {
		return err
	}
	if freshCluster {
		passwordFile, err := os.CreateTemp(filepath.Join(root, "data"), "initdb-password-")
		if err != nil {
			return err
		}
		passwordPath := passwordFile.Name()
		defer os.Remove(passwordPath)
		if err := restrictPortableFile(passwordPath); err != nil {
			passwordFile.Close()
			return err
		}
		if _, err := passwordFile.WriteString(provision.AdminPassword); err != nil {
			passwordFile.Close()
			return err
		}
		if err := passwordFile.Close(); err != nil {
			return err
		}
		fmt.Println("Initializing the local PostgreSQL database...")
		if err := command(filepath.Join(pgBin, "initdb.exe"), "-D", pgData, "-U", provision.AdminUser,
			"--auth-host=scram-sha-256", "--auth-local=scram-sha-256", "--encoding=UTF8", "--locale=C", "--pwfile="+passwordPath).Run(); err != nil {
			return fmt.Errorf("initialize PostgreSQL: %w", err)
		}
		if err := os.Remove(passwordPath); err != nil {
			return err
		}
	}
	pgCtl := filepath.Join(pgBin, "pg_ctl.exe")
	status := command(pgCtl, "-D", pgData, "status")
	status.Stdin, status.Stdout, status.Stderr = nil, nil, nil
	if err := status.Run(); err != nil {
		options := fmt.Sprintf("-h 127.0.0.1 -p %d", cfg.Database.Port)
		if err := command(pgCtl, "-D", pgData, "-l", filepath.Join(logs, "postgresql.log"), "-o", options, "-w", "-t", "30", "start").Run(); err != nil {
			return fmt.Errorf("start PostgreSQL: %w", err)
		}
		defer func() {
			if err := command(pgCtl, "-D", pgData, "-m", "fast", "-w", "-t", "30", "stop").Run(); err != nil {
				fmt.Fprintln(os.Stderr, "[Vestrail] stop PostgreSQL:", err)
			}
		}()
	}
	if provision != nil {
		if err := provisionDatabaseRole(root, cfg.Database, provision); err != nil {
			return err
		}
	}
	if migrateDB {
		fmt.Println("Portable database role is configured.")
		return nil
	}
	fmt.Println("Vestrail:", url)
	if !noBrowser {
		go func() {
			for i := 0; i < 45; i++ {
				if healthy(url) {
					openBrowser(url)
					return
				}
				time.Sleep(time.Second)
			}
		}()
	}
	return runEngine(root, "-addr="+addr, "-proxy="+proxy)
}

func validatePortableAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	value, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host != "127.0.0.1" || portErr != nil || value == 0 {
		return fmt.Errorf("portable addresses must use 127.0.0.1 and a port between 1 and 65535: %q", address)
	}
	return nil
}

func recoverEngine(root string) (string, error) {
	current := filepath.Join(root, "vestrail.exe")
	if _, err := os.Lstat(current); !errors.Is(err, os.ErrNotExist) {
		return current, err
	}
	if _, err := os.Lstat(filepath.Join(root, "vestrail.upgrade.json")); errors.Is(err, os.ErrNotExist) {
		current = filepath.Join(root, "artex.exe")
		if _, err := os.Lstat(current); !errors.Is(err, os.ErrNotExist) {
			return current, err
		}
	}
	lock, err := selfupdate.AcquireInstallLock(root)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	return current, selfupdate.RecoverLaunchPath(current)
}

func runEngine(root string, args ...string) error {
	delay := time.Second
	earlyFailures := 0
	for {
		current, err := recoverEngine(root)
		if err != nil {
			return err
		}
		started := time.Now()
		err = command(current, args...).Run()
		if err == nil {
			return nil
		}
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() == 78 {
			return err
		}
		if exit.ExitCode() == selfupdate.ExitRestart {
			delay = time.Second
			earlyFailures = 0
			continue
		}
		if time.Since(started) < 30*time.Second {
			earlyFailures++
			if earlyFailures >= 3 {
				return fmt.Errorf("engine failed to start three times (last exit code %d); see the error above and data/logs/postgresql.log: %w", exit.ExitCode(), err)
			}
		} else {
			earlyFailures = 0
			delay = time.Second
		}
		fmt.Fprintf(os.Stderr, "[Vestrail] engine exited with code %d; restarting in %s\n", exit.ExitCode(), delay)
		time.Sleep(delay)
		delay = min(delay*2, time.Minute)
	}
}

func validatePortableRuntime(root string) error {
	for _, relative := range []string{
		"runtime/pgsql/bin/initdb.exe", "runtime/pgsql/bin/postgres.exe", "runtime/pgsql/bin/pg_ctl.exe",
		"runtime/node/node.exe", "runtime/python/python3.exe", "runtime/chrome/chrome.exe",
	} {
		path := filepath.Join(root, filepath.FromSlash(relative))
		info, err := os.Stat(path)
		if err != nil || info.IsDir() {
			return fmt.Errorf("the portable package is incomplete: missing %s; extract the complete Windows release ZIP before starting", relative)
		}
	}
	return nil
}

func validatePortablePorts(addr, proxy string) error {
	if proxy == addr {
		return errors.New("the web and recording proxy must use different ports")
	}
	for _, address := range []string{addr, proxy} {
		if address == "" {
			continue
		}
		listener, err := net.Listen("tcp4", address)
		if err != nil {
			return fmt.Errorf("port is unavailable at %s; close the conflicting application or start with -addr=127.0.0.1:PORT -proxy=127.0.0.1:OTHER_PORT: %w", address, err)
		}
		listener.Close()
	}
	return nil
}

func writeStartupError(startupErr error) {
	executable, err := os.Executable()
	if err != nil {
		return
	}
	logs := filepath.Join(filepath.Dir(executable), "data", "logs")
	if err := os.MkdirAll(logs, 0700); err != nil {
		return
	}
	path := filepath.Join(logs, "launcher-error.log")
	message := fmt.Sprintf("%s [Vestrail] %v\n", time.Now().Format(time.RFC3339), startupErr)
	if err := os.WriteFile(path, []byte(message), 0600); err == nil {
		fmt.Fprintln(os.Stderr, "Startup error saved to", path)
	}
}

func loadConfiguration(root string) (configuration, error) {
	var cfg configuration
	path := filepath.Join(root, "config.json")
	data, err := os.ReadFile(path)
	if err == nil {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return cfg, fmt.Errorf("read config.json: %w", err)
		}
		if cfg.Database.Host != "127.0.0.1" || cfg.Database.Port < 1 || cfg.Database.Port > 65535 || cfg.Database.User == "" {
			return cfg, errors.New("portable config.json requires a local database at 127.0.0.1 with a valid port and user")
		}
		return cfg, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return cfg, err
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return cfg, err
	}
	cfg.Database.Port = listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	password := make([]byte, 24)
	if _, err := rand.Read(password); err != nil {
		return cfg, err
	}
	cfg.Database.Host = "127.0.0.1"
	cfg.Database.User = "vestrail"
	cfg.Database.Password = base64.RawURLEncoding.EncodeToString(password)
	cfg.Database.DBName = "vestrail"
	cfg.Database.SSLMode = "disable"
	cfg.SkillDir = "skills"
	data, err = json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return cfg, err
	}
	return cfg, os.WriteFile(path, append(data, '\n'), 0600)
}

func command(name string, args ...string) *exec.Cmd {
	cmd := exec.Command(name, args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	base := strings.ToLower(filepath.Base(name))
	if base != "vestrail.exe" && base != "artex.exe" {
		cmd.Env = slices.DeleteFunc(os.Environ(), func(entry string) bool {
			key, _, _ := strings.Cut(entry, "=")
			return strings.EqualFold(key, "VESTRAIL_CONFIG_MASTER_KEY")
		})
	}
	return cmd
}

func healthy(url string) bool {
	client := http.Client{Timeout: time.Second}
	response, err := client.Get(url + "/api/health")
	if err != nil {
		return false
	}
	defer response.Body.Close()
	var body struct {
		OK      bool   `json:"ok"`
		Service string `json:"service"`
	}
	return response.StatusCode == http.StatusOK && json.NewDecoder(response.Body).Decode(&body) == nil && body.OK && (body.Service == "vestrail" || body.Service == "artex")
}

func openBrowser(url string) {
	if err := command("rundll32.exe", "url.dll,FileProtocolHandler", url).Run(); err != nil {
		fmt.Fprintln(os.Stderr, "Open", url, "in your browser.")
	}
}
