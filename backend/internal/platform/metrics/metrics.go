// Package metrics is a tiny dependency-free metrics registry that renders the Prometheus text exposition format.
// Services expose it on their health port (GET /metrics, see platform/runtime). Labels are passed as key,value pairs.
package metrics

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
)

type series struct {
	name   string
	labels string // rendered {a="b",c="d"}
	kind   string // counter | gauge
	val    float64
}

// Registry holds counters and gauges. The zero value is not usable; use New or Default.
type Registry struct {
	mu     sync.Mutex
	series map[string]*series
	help   map[string]string
}

func New() *Registry { return &Registry{series: map[string]*series{}, help: map[string]string{}} }

// Default is the process-wide registry served by the admin /metrics endpoint.
var Default = New()

// Describe attaches a HELP line to a metric name.
func (r *Registry) Describe(name, help string) {
	r.mu.Lock()
	r.help[name] = help
	r.mu.Unlock()
}

func render(kv []string) string {
	if len(kv) < 2 {
		return ""
	}
	parts := make([]string, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		v := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(kv[i+1])
		parts = append(parts, fmt.Sprintf(`%s="%s"`, kv[i], v))
	}
	sort.Strings(parts)
	return "{" + strings.Join(parts, ",") + "}"
}

func (r *Registry) get(name, kind string, kv []string) *series {
	lbl := render(kv)
	k := name + lbl
	s := r.series[k]
	if s == nil {
		s = &series{name: name, labels: lbl, kind: kind}
		r.series[k] = s
	}
	return s
}

// Add increments a counter.
func (r *Registry) Add(name string, v float64, kv ...string) {
	r.mu.Lock()
	r.get(name, "counter", kv).val += v
	r.mu.Unlock()
}

// Inc increments a counter by one.
func (r *Registry) Inc(name string, kv ...string) { r.Add(name, 1, kv...) }

// Set sets a gauge.
func (r *Registry) Set(name string, v float64, kv ...string) {
	r.mu.Lock()
	r.get(name, "gauge", kv).val = v
	r.mu.Unlock()
}

// Reset removes every series of a metric (used for gauges whose label set changes, e.g. per-partition lag).
func (r *Registry) Reset(name string) {
	r.mu.Lock()
	for k, s := range r.series {
		if s.name == name {
			delete(r.series, k)
		}
	}
	r.mu.Unlock()
}

// Value returns the current value of a series (tests).
func (r *Registry) Value(name string, kv ...string) float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s := r.series[name+render(kv)]; s != nil {
		return s.val
	}
	return 0
}

// Render renders every series in Prometheus text format.
func (r *Registry) Render(w io.Writer) {
	r.mu.Lock()
	all := make([]*series, 0, len(r.series))
	for _, s := range r.series {
		all = append(all, s)
	}
	help := map[string]string{}
	for k, v := range r.help {
		help[k] = v
	}
	r.mu.Unlock()
	sort.Slice(all, func(i, j int) bool {
		if all[i].name != all[j].name {
			return all[i].name < all[j].name
		}
		return all[i].labels < all[j].labels
	})
	last := ""
	for _, s := range all {
		if s.name != last {
			if h := help[s.name]; h != "" {
				fmt.Fprintf(w, "# HELP %s %s\n", s.name, h)
			}
			fmt.Fprintf(w, "# TYPE %s %s\n", s.name, s.kind)
			last = s.name
		}
		fmt.Fprintf(w, "%s%s %g\n", s.name, s.labels, s.val)
	}
}

// Handler serves the registry.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		r.Render(w)
	})
}
