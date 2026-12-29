package console

import (
	"errors"

	"buf.build/go/protovalidate"
	"github.com/jim-technologies/temporaless/adapters/go/console/configv1"
)

// ValidateConfig enforces the buf.validate schema constraints declared on
// temporaless.console.v1.ConsoleConfig.
func ValidateConfig(config *configv1.ConsoleConfig) error {
	if config == nil {
		return errors.New("console: configuration is required")
	}
	return protovalidate.Validate(config)
}
