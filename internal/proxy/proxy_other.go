//go:build !darwin && !windows

package proxy

func readOSProxy() SystemProxy {
	return SystemProxy{}
}
