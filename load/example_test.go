package load_test

import (
	"fmt"
	"time"

	"github.com/clnv/tengen/load"
)

func ExampleOpen() {
	profile := load.Open(2_000,
		load.WarmupRate("warm-up", 0, 500, 30*time.Second),
		load.HoldRate("baseline", 500, 2*time.Minute),
		load.RampRate("stress", 500, 2_000, time.Minute),
		load.HoldRate("peak", 2_000, 2*time.Minute),
		load.CooldownRate("cool-down", 2_000, 0, 30*time.Second),
	)
	fmt.Println(profile.Validate())
	// Output: <nil>
}

func ExampleClosed() {
	profile := load.Closed(
		load.WarmupVUs("warm-up", 0, 10, 30*time.Second),
		load.HoldVUs("steady", 10, 5*time.Minute),
		load.CooldownVUs("cool-down", 10, 0, 30*time.Second),
	)
	fmt.Println(profile.Validate())
	// Output: <nil>
}
