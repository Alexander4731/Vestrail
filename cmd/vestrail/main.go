// Command vestrail runs the Vestrail backend: the PostgreSQL graph stores,
// the local SQLite traffic index and external traffic bodies,
// the event-driven exploration engine, and the JSON HTTP API consumed by the
// shadcn/ui frontend.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/config"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/internal/env"
	"github.com/Alexander4731/Vestrail/selfupdate"
	"github.com/Alexander4731/Vestrail/server"
	"github.com/jackc/pgx/v5/pgconn"
)

const exitRuntimeLockHeld = 78

// version is the build version, injected at release time via
// -ldflags "-X main.version=<tag>". Defaults to "dev" for local builds.
var version = "dev"

const banner = `
  Vestrail
  ────────
`

// printBanner writes the startup banner + version/runtime info to stdout.
func printBanner(addr string) {
	fmt.Print(banner)
	fmt.Println("  AI 自主渗透测试系统")
	fmt.Printf("  版本 %s  ·  %s/%s  ·  %s  ·  监听 %s\n\n",
		version, runtime.GOOS, runtime.GOARCH, runtime.Version(), addr)
}

// main only maps run's result onto the process exit code. The exit code is part
// of the update protocol — the supervising start script reads it to decide
// whether to relaunch us (see selfupdate.ExitRestart) — so the body has to live
// in a function that can *return* rather than os.Exit past its own defers.
func main() {
	os.Exit(run())
}

func run() (code int) {
	var (
		addr     = flag.String("addr", ":8787", "HTTP listen address")
		dataDir  = flag.String("data", filepath.Join(config.BaseDir(), "data"), "local data directory for traffic index, bodies and private keys; main records are in PostgreSQL (default: data/ next to the executable)")
		proxy    = flag.String("proxy", "127.0.0.1:8788", "traffic recording proxy address (empty to disable)")
		stageZip = flag.String("stage-update", "", "stage a signed local release zip while the engine is stopped")
		stageTag = flag.String("release-tag", "", "exact release tag for -stage-update")
	)
	flag.Parse()
	if *stageZip != "" || *stageTag != "" {
		if *stageZip == "" || *stageTag == "" {
			log.Print("-stage-update and -release-tag must be supplied together")
			return 2
		}
		if err := selfupdate.StageLocal(*stageZip, *stageTag, version); err != nil {
			log.Printf("离线暂存失败: %v", err)
			if errors.Is(err, selfupdate.ErrInstallLockHeld) {
				return exitRuntimeLockHeld
			}
			return 1
		}
		log.Print("发布包已验签并暂存，下次启动时换装")
		return 0
	}

	// hand the build version to the server package so GET /api/health can report it
	// to the frontend top bar.
	server.BuildVersion = version

	printBanner(*addr)

	// capture backend logs into the in-memory sink (still to stderr) so the /logs
	// page can show a live log stream. Do this first, to catch startup logs too.
	server.StartLogCapture()

	paths, err := selfupdate.ResolvePaths()
	if err != nil {
		log.Printf("定位安装目录失败：%v", err)
		return 1
	}
	installLock, err := selfupdate.AcquireInstallLock(paths.Dir)
	if err != nil {
		log.Printf("初始化安装目录失败：%v", err)
		if errors.Is(err, selfupdate.ErrInstallLockHeld) {
			return exitRuntimeLockHeld
		}
		return 1
	}
	defer installLock.Close()

	// Self-update bootstrap: swap in a staged binary, or count a post-swap boot
	// attempt and roll back if the new build keeps dying. Must run before we open
	// the stores or bind a port — this may end with "exit and let the start script
	// relaunch me", and there is no point paying for either first.
	action, upState := selfupdate.Bootstrap(version, func(target string) error {
		return selfupdate.CheckRollbackData(*dataDir, target, readRollbackFloor)
	})
	server.SetBootUpdateState(upState)
	if action == selfupdate.Restart {
		return selfupdate.ExitRestart
	}

	// surface which config file the binary reads (absolute, so `go run`'s relative
	// "config.json" — resolved against the CWD — is unambiguous).
	cfgPath := config.Path()
	if abs, e := filepath.Abs(cfgPath); e == nil {
		cfgPath = abs
	}
	if _, e := os.Stat(cfgPath); e == nil {
		log.Printf("[config] 配置文件: %s", cfgPath)
	} else {
		log.Printf("[config] 配置文件: %s (不存在 — 将仅尝试环境变量 VESTRAIL_PG_DSN)", cfgPath)
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, shutdown := shutdownContext(sigCtx)
	defer shutdown(agent.AbortShutdown)
	if err := prepareConfigMasterKey(*dataDir); err != nil {
		log.Printf("初始化配置加密密钥失败: %v", err)
		return 1
	}

	var retryUntil time.Time
	if upState.Pending {
		retryUntil = time.Now().Add(15 * time.Second)
	}
	runtimeLost := func(err error) { shutdown(runtimeShutdownCause(err)) }
	mgr, runtimeLock, err := server.OpenRuntimeManager(ctx, *dataDir, *proxy, runtimeLost)
	for retryableDatabaseStartup(err) && time.Now().Before(retryUntil) && ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-time.After(500 * time.Millisecond):
			mgr, runtimeLock, err = server.OpenRuntimeManager(ctx, *dataDir, *proxy, runtimeLost)
		}
	}
	if err != nil {
		log.Printf("初始化运行实例失败: %v", err)
		if errors.Is(err, db.ErrRuntimeLockHeld) {
			return exitRuntimeLockHeld
		}
		return 1
	}
	defer func() { code = shutdownFailureExitCode(code, mgr.Close()) }()
	defer runtimeLock.Close()
	defer mgr.CloseProxy()
	if err := os.Unsetenv(db.ConfigMasterKeyEnv); err != nil {
		log.Printf("无法从子进程继承环境移除配置主密钥: %v", err)
		return 1
	}

	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Printf("监听 HTTP 失败: %v", err)
		return 1
	}
	defer listener.Close()

	skillDir := config.SkillDir()
	if abs, err := filepath.Abs(skillDir); err == nil {
		skillDir = abs
	}
	log.Printf("[config] skill 目录: %s", skillDir)
	keyDir := env.Get("VESTRAIL_JWT_KEY_DIR")
	if keyDir == "" {
		keyDir = config.BaseDir()
	}
	srv := server.New(ctx, mgr, skillDir, *dataDir, keyDir, installLock)
	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	log.Printf("Vestrail %s backend listening on %s (data=%s, workers=%d)", version, listener.Addr(), *dataDir, mgr.Workers())
	serveErr := make(chan error, 1)
	go func() { serveErr <- httpSrv.Serve(listener) }()
	var settle *time.Timer
	if upState.Pending {
		settle = time.AfterFunc(selfupdate.SettleDelay, func() {
			selfupdate.ConfirmBoot(srv.UpdateDegradation())
		})
		defer settle.Stop()
	}

	// Signals stop normally; runtime failures must restart rather than silently
	// stopping the supervisor. Updates keep their dedicated restart exit code.
	select {
	case <-ctx.Done():
		code = shutdownExitCode(ctx)
		if code != 0 {
			log.Printf("后台异常停止: %v", context.Cause(ctx))
		}
		if settle != nil && settle.Stop() && code == 0 && sigCtx.Err() != nil {
			selfupdate.ConfirmBoot(srv.UpdateDegradation())
		}
	case <-server.RestartRequested():
		code = selfupdate.ExitRestart
		shutdown(agent.AbortShutdown)
	case err := <-serveErr:
		log.Printf("HTTP 服务退出: %v", err)
		code = 1
		shutdown(err)
	}

	shutdown(agent.AbortShutdown)
	mgr.CloseProxy()
	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP 服务关闭超时: %v", err)
		code = shutdownFailureExitCode(code, err)
		_ = httpSrv.Close()
	}
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer drainCancel()
	if err := srv.Shutdown(drainCtx); err != nil {
		log.Printf("后台执行尚未完成关闭: %v", err)
		code = shutdownFailureExitCode(code, err)
	}
	return code
}

func shutdownExitCode(ctx context.Context) int {
	cause := context.Cause(ctx)
	if cause == nil || (errors.Is(cause, agent.AbortShutdown) && !errors.Is(cause, db.ErrRuntimeLockLost)) {
		return 0
	}
	return 1
}

func runtimeShutdownCause(err error) error {
	return fmt.Errorf("%w: %w", agent.AbortShutdown, err)
}

func shutdownFailureExitCode(code int, err error) int {
	if code == 0 && err != nil {
		return 1
	}
	return code
}

func readRollbackFloor() (string, error) {
	dsn, _, err := db.DSN()
	if err != nil {
		return "", errors.New("database configuration unavailable")
	}
	conn, err := sql.Open("pgx", dsn)
	if err != nil {
		return "", errors.New("database connection unavailable")
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return db.ReadRollbackFloor(ctx, conn)
}

func retryableDatabaseStartup(err error) bool {
	var networkErr *net.OpError
	var pgErr *pgconn.PgError
	return errors.As(err, &networkErr) || (errors.As(err, &pgErr) && pgErr.Code == "57P03")
}

// shutdownContext deliberately does not derive from signalCtx. If it did, the
// parent's plain context.Canceled could win the race before AbortShutdown was
// attached to the child, losing the diagnostic cause in every running Agent.
func shutdownContext(signalCtx context.Context) (context.Context, context.CancelCauseFunc) {
	ctx, shutdown := context.WithCancelCause(context.Background())
	go func() {
		select {
		case <-signalCtx.Done():
			shutdown(agent.AbortShutdown)
		case <-ctx.Done():
		}
	}()
	return ctx, shutdown
}
