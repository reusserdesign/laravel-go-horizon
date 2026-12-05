//go:build unix

package horizon

import (
	"os"
	"syscall"
)

// Signals traps the signals that Laravel's Horizon listens for: SIGTERM and
// SIGINT stop the master supervisor after its running jobs, SIGUSR2 pauses
// it, and SIGCONT continues it.
func (*horizonCommand) Signals() []os.Signal {
	return []os.Signal{syscall.SIGTERM, syscall.SIGINT, syscall.SIGUSR2, syscall.SIGCONT}
}

// signalAction is what the master supervisor does on s.
func signalAction(s os.Signal) string {
	switch s {
	case syscall.SIGUSR2:
		return "pause"
	case syscall.SIGCONT:
		return "continue"
	}

	return "terminate"
}

// terminateSignal stops the horizon command.
var terminateSignal os.Signal = syscall.SIGTERM
