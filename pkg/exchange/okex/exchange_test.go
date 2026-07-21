package okex

import (
	"context"
	"strings"
	"testing"

	"github.com/c9s/bbgo/pkg/fixedpoint"
	"github.com/c9s/bbgo/pkg/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_clientOrderIdRegex(t *testing.T) {
	t.Run("empty client order id", func(t *testing.T) {
		assert.True(t, clientOrderIdRegex.MatchString(""))
	})

	t.Run("mixed of digit and char", func(t *testing.T) {
		assert.True(t, clientOrderIdRegex.MatchString("1s2f3g4h5j"))
	})

	t.Run("mixed of 16 chars and 16 digit", func(t *testing.T) {
		assert.True(t, clientOrderIdRegex.MatchString(strings.Repeat("s", 16)+strings.Repeat("1", 16)))
	})

	t.Run("out of maximum length", func(t *testing.T) {
		assert.False(t, clientOrderIdRegex.MatchString(strings.Repeat("s", 33)))
	})

	t.Run("invalid char: `-`", func(t *testing.T) {
		assert.False(t, clientOrderIdRegex.MatchString(uuid.NewString()))
	})
}

func TestNew_SimulatedTradingEnvironment(t *testing.T) {
	t.Setenv("OKEX_SIMULATED_TRADING", "true")
	exchange := New("key", "secret", "passphrase")

	request, err := exchange.client.NewAuthenticatedRequest(
		context.Background(), "GET", "/api/v5/account/positions", nil, nil,
	)
	require.NoError(t, err)
	assert.Equal(t, "1", request.Header.Get("x-simulated-trading"))
}

func TestNewTakeProfitAndStopLossOrderRequest(t *testing.T) {
	market := types.Market{
		Symbol:        "SUIUSDT",
		BaseCurrency:  "SUI",
		QuoteCurrency: "USDT",
		StepSize:      fixedpoint.MustNewFromString("0.0001"),
		TickSize:      fixedpoint.MustNewFromString("0.0001"),
	}

	testCases := []struct {
		name     string
		base     string
		quote    string
		wantSide string
		wantSize string
	}{
		{
			name:     "incident long uses base instead of quote",
			base:     "62.7740631",
			quote:    "-48.0472",
			wantSide: "sell",
			wantSize: "62.7740",
		},
		{
			name:     "residual long uses remaining base",
			base:     "14.7268631",
			quote:    "-11.36678451",
			wantSide: "sell",
			wantSize: "14.7268",
		},
		{
			name:     "short uses absolute base",
			base:     "-3.12509",
			quote:    "2.4",
			wantSide: "buy",
			wantSize: "3.1250",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			position := types.NewPositionFromMarket(market)
			position.Base = fixedpoint.MustNewFromString(tc.base)
			position.Quote = fixedpoint.MustNewFromString(tc.quote)
			tp := fixedpoint.MustNewFromString("0.801")
			sl := fixedpoint.MustNewFromString("0.766")
			position.TpTriggerPx = &tp
			position.SlTriggerPx = &sl

			request := (&Exchange{}).newTakeProfitAndStopLossOrderRequest(position)
			params, err := request.GetParameters()
			require.NoError(t, err)

			assert.Equal(t, "SUI-USDT", params["instId"])
			assert.Equal(t, tc.wantSide, params["side"])
			assert.Equal(t, tc.wantSize, params["sz"])
			assert.Equal(t, true, params["reduceOnly"])
			assert.Equal(t, true, params["cxlOnClosePos"])
			assert.Equal(t, "0.8010", params["tpTriggerPx"])
			assert.Equal(t, "0.7660", params["slTriggerPx"])
			assert.Equal(t, "-1", params["tpOrdPx"])
			assert.Equal(t, "-1", params["slOrdPx"])
		})
	}
}
