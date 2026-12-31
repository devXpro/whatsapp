//go:build e2e

package main

import (
	"os"
	"time"

	"github.com/devXpro/whatsapp/internal/e2efake"
)

// The end-to-end test's build: the workers serve internal/e2efake instead of WhatsApp, and serve listens where the
// test says. The module's image is built without the e2e tag, so none of this is in it.
func init() {
	newOpener = e2efake.NewOpener
	sendGap = time.Millisecond
	listenAddr = func() string {
		if a := os.Getenv("WHATSAPP_E2E_LISTEN"); a != "" {
			return a
		}
		return defaultListen
	}
}
