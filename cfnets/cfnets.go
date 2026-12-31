package cfnets

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

type CFNets struct {
	Nets []net.IPNet
}

func NewCFNets() (*CFNets, error) {
	ret := &CFNets{
		Nets: make([]net.IPNet, 0, 16),
	}
	err := ret.add("https://www.cloudflare.com/ips-v4")
	if err != nil {
		return nil, err
	}
	err = ret.add("https://www.cloudflare.com/ips-v6")
	if err != nil {
		return nil, err
	}
	return ret, nil
}

func (cn *CFNets) add(url string) error {
	cl := http.Client{
		Timeout: 10 * time.Second,
	}
	rsp, err := cl.Get(url)
	if err != nil {
		return fmt.Errorf("cf nets %q get %w", url, err)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != 200 {
		return fmt.Errorf("cf nets %q got not 200 %q", url, rsp.Status)
	}
	cfb, err := io.ReadAll(rsp.Body)
	if err != nil {
		return fmt.Errorf("cf nets %q read %w", url, err)
	}
	before := len(cn.Nets)
	for s := range strings.Lines(string(cfb)) {
		line := strings.TrimSpace(s)
		if line == "" {
			continue
		}
		_, n, err := net.ParseCIDR(line)
		if err != nil {
			return fmt.Errorf("cf nets %q: parse %q: %w", url, line, err)
		}
		cn.Nets = append(cn.Nets, *n)
	}
	if len(cn.Nets) == before {
		return fmt.Errorf("cf nets %q: empty list", url)
	}
	return nil
}

func (cn *CFNets) RequestIP(r *http.Request) (string, bool) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return r.RemoteAddr, false
	}
	for _, n := range cn.Nets {
		if n.Contains(ip) {
			if h := strings.TrimSpace(r.Header.Get("CF-Connecting-IP")); h != "" {
				if p := net.ParseIP(h); p != nil {
					return p.String(), true
				}
			}
			return ip.String(), true
		}
	}
	return ip.String(), false
}
