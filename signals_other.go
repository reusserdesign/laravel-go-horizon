//go:build !unix

package horizon

import "os"

// Signals traps the interrupt signal, which stops the master supervisor
// after its running jobs.
func (*horizonCommand) Signals() []os.Signal {
	return []os.Signal{os.Interrupt}
}

// signalAction is what the master supervisor does on s.
func signalAction(os.Signal) string {
	return "terminate"
}

// terminateSignal stops the horizon command.
var terminateSignal os.Signal = os.Interrupt
