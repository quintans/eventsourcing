package test

import (
	"fmt"
	"math/rand"
)

// RandStr returns a name for a table or a topic. The range is wide because the tests share the same server,
// and the width is fixed so that no name is the start of another.
func RandStr(str string) string {
	return fmt.Sprintf("%s%09d", str, rand.Intn(1_000_000_000))
}
