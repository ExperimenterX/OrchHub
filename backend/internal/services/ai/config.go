package ai

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"orchhub/internal/platform/config"
	"orchhub/internal/services/ai/extract"
)

type Config struct {
	config.Common
	EmailAddr       string
	ApplicationAddr string
	Concurrency     int
	ModelMode       string // scripted | llm
	LLM             extract.Options

	// agent runtime limits (all env-configurable)
	AgentMaxSteps           int // model turns per email
	AgentMaxToolCalls       int // tool calls per email
	AgentMaxCreates         int // create_application per email
	AgentMaxMutationsPerApp int
	AgentRunTokenBudget     int // provider tokens per email across all model calls; 0 = unlimited
	ModelTimeout            time.Duration
	MaxOutputTokens         int
	MaxEmailChars           int // body characters sent to the model
	MaxSubjectChars         int
	MaxFromChars            int
}

func LoadConfig() Config {
	c := Config{
		Common:          config.LoadCommon("ai", "ai"),
		EmailAddr:       config.Str("EMAIL_ADDR", "email:9000"),
		ApplicationAddr: config.Str("APPLICATION_ADDR", "application:9000"),
		Concurrency:     config.Int("AI_CONCURRENCY", 4),
		LLM: extract.Options{
			LLMProvider:          config.Str("LLM_PROVIDER", "fake"),
			LLMModel:             config.Str("LLM_MODEL", ""),
			LLMAPIKey:            config.Str("LLM_API_KEY", ""),
			LLMBaseURL:           config.Str("LLM_BASE_URL", ""),
			LLMAllowEmailContent: config.Bool("LLM_ALLOW_EMAIL_CONTENT", false),
			LLMReasoningEffort:   config.Str("LLM_REASONING_EFFORT", ""),
		},
		AgentMaxSteps:           config.Int("AGENT_MAX_STEPS", 5),
		AgentMaxToolCalls:       config.Int("AGENT_MAX_TOOL_CALLS", 8),
		AgentMaxCreates:         config.Int("AGENT_MAX_CREATES", 1),
		AgentMaxMutationsPerApp: config.Int("AGENT_MAX_MUTATIONS_PER_APP", 3),
		AgentRunTokenBudget:     config.Int("AGENT_RUN_TOKEN_BUDGET", 0),
		ModelTimeout:            config.Seconds("LLM_CALL_TIMEOUT_SECONDS", 90*time.Second),
		MaxOutputTokens:         config.Int("LLM_MAX_OUTPUT_TOKENS", 1500),
		MaxEmailChars:           config.Int("AGENT_MAX_EMAIL_CHARS", 12000),
		MaxSubjectChars:         config.Int("AGENT_MAX_SUBJECT_CHARS", 300),
		MaxFromChars:            config.Int("AGENT_MAX_FROM_CHARS", 300),
	}
	c.ModelMode = strings.ToLower(config.Str("AI_MODEL_MODE", ""))
	if c.ModelMode == "" { // scripted when no real provider is configured
		c.ModelMode = "llm"
		if p := strings.ToLower(c.LLM.LLMProvider); p == "fake" || p == "" {
			c.ModelMode = "scripted"
		}
	}
	return c
}

func (c Config) Validate() error {
	if c.DatabaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	switch c.ModelMode {
	case "scripted":
	case "llm":
		if p := strings.ToLower(c.LLM.LLMProvider); p == "fake" || p == "" {
			return errors.New("AI_MODEL_MODE=llm needs LLM_PROVIDER=openai|anthropic|ollama")
		}
	default:
		return fmt.Errorf("AI_MODEL_MODE must be scripted or llm, got %q", c.ModelMode)
	}
	for name, v := range map[string]int{"AGENT_MAX_STEPS": c.AgentMaxSteps, "AGENT_MAX_TOOL_CALLS": c.AgentMaxToolCalls,
		"AGENT_MAX_MUTATIONS_PER_APP": c.AgentMaxMutationsPerApp, "LLM_MAX_OUTPUT_TOKENS": c.MaxOutputTokens,
		"AGENT_MAX_EMAIL_CHARS": c.MaxEmailChars} {
		if v < 1 {
			return fmt.Errorf("%s must be >= 1", name)
		}
	}
	if c.AgentMaxCreates < 0 || c.AgentRunTokenBudget < 0 {
		return errors.New("AGENT_MAX_CREATES and AGENT_RUN_TOKEN_BUDGET must be >= 0")
	}
	return nil
}
