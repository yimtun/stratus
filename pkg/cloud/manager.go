package cloud

import (
	"fmt"
	"sync"
)

// Factory builds a Cloud implementation. It is called lazily the first time a
// given provider is needed, so the controller only requires credentials for the
// clouds it actually provisions onto.
type Factory func() (Cloud, error)

var (
	registryMu sync.Mutex
	registry   = map[Provider]Factory{}
)

// Register wires a Provider to its Factory. Each cloud package calls this from
// an init() so importing the package is enough to make the cloud available.
func Register(p Provider, f Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	registry[p] = f
}

// Manager hands out Cloud implementations by Provider, building each one at most
// once.
type Manager struct {
	mu     sync.Mutex
	clouds map[Provider]Cloud
}

// NewManager returns an empty Manager. Clouds are constructed on first Get.
func NewManager() *Manager {
	return &Manager{clouds: map[Provider]Cloud{}}
}

// Get returns the Cloud for p, constructing it via its registered Factory on
// first use. It errors if p is unknown or its Factory fails (e.g. missing
// credentials).
func (m *Manager) Get(p Provider) (Cloud, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if c, ok := m.clouds[p]; ok {
		return c, nil
	}

	registryMu.Lock()
	f, ok := registry[p]
	registryMu.Unlock()
	if !ok {
		return nil, fmt.Errorf("unsupported cloud provider %q", p)
	}

	c, err := f()
	if err != nil {
		return nil, fmt.Errorf("init cloud %q: %w", p, err)
	}
	m.clouds[p] = c
	return c, nil
}
