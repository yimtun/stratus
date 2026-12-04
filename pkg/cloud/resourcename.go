package cloud

import (
	"crypto/sha256"
	"fmt"
)

// ResourceName maps an opaque CSI request name onto a short, deterministic
// identifier valid for GCE disks, GCE labels and Azure managed resources.
func ResourceName(name string) string {
	sum := sha256.Sum256([]byte(name))
	return fmt.Sprintf("stratus-%x", sum[:16])
}
