package chainedkv

import (
	"testing"

	. "github.com/onsi/ginkgo/v2/dsl/core"
	. "github.com/onsi/gomega"
)

func TestChainedkv(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "chainedkv suite")
}
