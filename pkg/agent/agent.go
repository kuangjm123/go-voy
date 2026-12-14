package agent

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"time"
)

// Options configures the govoy-agent supervisor.
type Options struct {
	Cert               CertOptions
	UpstreamADSAddr    string
	UpstreamServerName string
	XDSProxyListenAddr string
	ProbeAddress       string // default 0.0.0.0:15021
	MetricsAddress     string // default 0.0.0.0:15020
	GovoyBinary        string // default govoy
	GovoyAdminAddress  string // default 127.0.0.1:9901
	RuntimeDir         string // default /var/run/govoy or os.TempDir()
	DrainGracePeriod   time.Duration
	Bootstrap          BootstrapOptions
}

// Agent supervises the govoy data plane, xDS Proxy, CertProvider, and probes.
type Agent struct {
	opts     Options
	certs    *CertProvider
	xdsProxy *XDSProxy

	draining   atomic.Bool
	httpClient *http.Client
	probeSrv   *http.Server
	metricsSrv *http.Server
}

// New builds an Agent and initializes its CertProvider.
func New(opts Options) (*Agent, error) {
	if opts.ProbeAddress == "" {
		opts.ProbeAddress = "0.0.0.0:15021"
	}
	if opts.MetricsAddress == "" {
		opts.MetricsAddress = "0.0.0.0:15020"
	}
	if opts.GovoyBinary == "" {
		opts.GovoyBinary = "govoy"
	}
	if opts.GovoyAdminAddress == "" {
		opts.GovoyAdminAddress = "127.0.0.1:9901"
	}
	if opts.RuntimeDir == "" {
		opts.RuntimeDir = filepath.Join(os.TempDir(), "govoy-agent")
	}
	if opts.DrainGracePeriod <= 0 {
		opts.DrainGracePeriod = 5 * time.Second
	}
	if opts.XDSProxyListenAddr == "" {
		opts.XDSProxyListenAddr = "127.0.0.1:0"
	}

	certs, err := NewCertProvider(opts.Cert)
	if err != nil {
		return nil, err
	}
	return &Agent{
		opts:       opts,
		certs:      certs,
		httpClient: &http.Client{Timeout: 2 * time.Second},
	}, nil
}

// Run executes the full pilot-agent-style lifecycle until ctx is canceled or
// the child govoy process exits.
func (a *Agent) Run(ctx context.Context) error {
	if err := os.MkdirAll(a.opts.RuntimeDir, 0o755); err != nil {
		return fmt.Errorf("agent: mkdir %s: %w", a.opts.RuntimeDir, err)
	}

	// 1. Fetch initial SPIFFE certificate from control-plane CA before starting xDS/govoy.
	if err := a.certs.EnsureInitial(ctx); err != nil {
		return err
	}
	go a.certs.RunRotation(ctx)

	// 2. Start local xDS Proxy (mTLS upstream, plaintext downstream).
	a.xdsProxy = NewXDSProxy(a.opts.XDSProxyListenAddr, a.opts.UpstreamADSAddr, a.opts.UpstreamServerName, a.certs)
	proxyAddr, err := a.xdsProxy.Start()
	if err != nil {
		return fmt.Errorf("agent: start xds proxy: %w", err)
	}
	defer a.xdsProxy.Stop()

	// 3. Render dynamic bootstrap.yaml pointing to local xDS Proxy.
	bOpts := a.opts.Bootstrap
	bOpts.XDSProxyAddress = proxyAddr
	if bOpts.AdminAddress == "" {
		bOpts.AdminAddress = a.opts.GovoyAdminAddress
	}
	rendered, err := RenderBootstrap(bOpts)
	if err != nil {
		return err
	}
	bootPath := filepath.Join(a.opts.RuntimeDir, "bootstrap.yaml")
	if err := os.WriteFile(bootPath, rendered, 0o644); err != nil {
		return fmt.Errorf("agent: write %s: %w", bootPath, err)
	}

	// 4. Start probe (:15021) and metrics (:15020) servers.
	if err := a.startHTTPServers(); err != nil {
		return err
	}
	defer a.stopHTTPServers()

	// 5. Launch and supervise govoy child process.
	cmd := exec.Command(a.opts.GovoyBinary, "-c", bootPath)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("agent: start govoy: %w", err)
	}
	log.Printf("govoy-agent started: pid=%d xds_proxy=%s probe=%s spiffe=%s",
		cmd.Process.Pid, proxyAddr, a.opts.ProbeAddress, a.certs.opts.SPIFFEID)

	childDone := make(chan error, 1)
	go func() {
		childDone <- cmd.Wait()
	}()

	select {
	case err := <-childDone:
		return err
	case <-ctx.Done():
		// Higress/Istio graceful drain: fail readiness first, wait for LB propagation, then signal govoy.
		a.draining.Store(true)
		log.Printf("govoy-agent draining: readiness set to 503 for %s", a.opts.DrainGracePeriod)
		time.Sleep(a.opts.DrainGracePeriod)
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case err := <-childDone:
			return err
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			return <-childDone
		}
	}
}

func (a *Agent) startHTTPServers() error {
	probeMux := http.NewServeMux()
	probeMux.HandleFunc("/healthz/ready", a.handleReady)
	probeMux.HandleFunc("/healthz/live", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	probeMux.HandleFunc("/stats/prometheus", a.handlePrometheus)

	probeLn, err := net.Listen("tcp", a.opts.ProbeAddress)
	if err != nil {
		return fmt.Errorf("agent: listen probe %s: %w", a.opts.ProbeAddress, err)
	}
	a.probeSrv = &http.Server{Handler: probeMux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = a.probeSrv.Serve(probeLn) }()

	if a.opts.MetricsAddress != "" && a.opts.MetricsAddress != a.opts.ProbeAddress {
		mMux := http.NewServeMux()
		mMux.HandleFunc("/stats/prometheus", a.handlePrometheus)
		mLn, err := net.Listen("tcp", a.opts.MetricsAddress)
		if err != nil {
			_ = a.probeSrv.Close()
			return fmt.Errorf("agent: listen metrics %s: %w", a.opts.MetricsAddress, err)
		}
		a.metricsSrv = &http.Server{Handler: mMux, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = a.metricsSrv.Serve(mLn) }()
	}
	return nil
}

func (a *Agent) stopHTTPServers() {
	shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if a.probeSrv != nil {
		_ = a.probeSrv.Shutdown(shutCtx)
	}
	if a.metricsSrv != nil {
		_ = a.metricsSrv.Shutdown(shutCtx)
	}
}

func (a *Agent) isReady() bool {
	if a.draining.Load() || !a.certs.Ready() {
		return false
	}
	resp, err := a.httpClient.Get("http://" + a.opts.GovoyAdminAddress + "/ready")
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (a *Agent) handleReady(w http.ResponseWriter, _ *http.Request) {
	if a.isReady() {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
		return
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte("not ready\n"))
}

func (a *Agent) handlePrometheus(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	cs := a.certs.Stats()
	readyVal := 0
	if cs.Ready {
		readyVal = 1
	}
	_, _ = fmt.Fprintf(w, "# TYPE govoy_agent_cert_ready gauge\ngovoy_agent_cert_ready %d\n", readyVal)
	_, _ = fmt.Fprintf(w, "# TYPE govoy_agent_cert_expiry_unix gauge\ngovoy_agent_cert_expiry_unix %d\n", cs.ExpiryUnix)
	_, _ = fmt.Fprintf(w, "# TYPE govoy_agent_cert_renew_success_total counter\ngovoy_agent_cert_renew_success_total %d\n", cs.RenewSuccessTotal)
	_, _ = fmt.Fprintf(w, "# TYPE govoy_agent_cert_renew_failure_total counter\ngovoy_agent_cert_renew_failure_total %d\n", cs.RenewFailureTotal)
	if a.xdsProxy != nil {
		_, _ = fmt.Fprintf(w, "# TYPE govoy_agent_xds_proxy_active_streams gauge\ngovoy_agent_xds_proxy_active_streams %d\n", a.xdsProxy.activeStreams.Load())
		_, _ = fmt.Fprintf(w, "# TYPE govoy_agent_xds_proxy_reconnect_total counter\ngovoy_agent_xds_proxy_reconnect_total %d\n", a.xdsProxy.upstreamReconnects.Load())
	}
	if resp, err := a.httpClient.Get("http://" + a.opts.GovoyAdminAddress + "/stats"); err == nil {
		defer resp.Body.Close()
		_, _ = w.Write([]byte("# govoy_admin_stats "))
		_, _ = io.Copy(w, io.LimitReader(resp.Body, 1<<20))
	}
}
