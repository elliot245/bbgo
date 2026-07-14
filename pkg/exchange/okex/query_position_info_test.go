package okex

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Fixture reproducing the 2026-07-14 live incident (trading-gpt#103): a real
// open cross-margin net long of 63.4300065 SUI that QueryPositionInfo used to
// report as Base=0 because it never queried the position at all. Row schema is
// the REST GET /api/v5/account/positions payload (same as WS "positions").
const incidentLongRow = `{
	"instType": "MARGIN",
	"instId": "SUI-USDT",
	"mgnMode": "cross",
	"posId": "1783972884305",
	"posSide": "net",
	"pos": "63.4300065",
	"posCcy": "SUI",
	"availPos": "63.4300065",
	"avgPx": "0.7211",
	"upl": "0.5360685753835881",
	"uplRatio": "0.0347",
	"lever": "3",
	"liab": "-45.78660327",
	"liabCcy": "USDT",
	"tradeId": "812345678",
	"ccy": "USDT",
	"last": "0.7306",
	"uTime": "1783972884306",
	"cTime": "1783972884305"
}`

func parseRows(t *testing.T, rowsJSON string) []PositionUpdateEvent {
	t.Helper()
	var rows []PositionUpdateEvent
	assert.NoError(t, json.Unmarshal([]byte(rowsJSON), &rows))
	return rows
}

func TestSelectLivePositionRow(t *testing.T) {
	t.Run("incident long row is selected", func(t *testing.T) {
		rows := parseRows(t, "["+incidentLongRow+"]")
		row, ok := selectLivePositionRow(rows, "SUI-USDT")
		assert.True(t, ok)
		assert.Equal(t, "63.4300065", row.Pos.String())
	})

	t.Run("zeroed row after close means flat", func(t *testing.T) {
		rows := parseRows(t, `[{"instType":"MARGIN","instId":"SUI-USDT","mgnMode":"cross","posSide":"net","pos":"0","tradeId":"","uTime":"1783972884306","cTime":"1783972884305"}]`)
		_, ok := selectLivePositionRow(rows, "SUI-USDT")
		assert.False(t, ok)
	})

	t.Run("no rows means flat", func(t *testing.T) {
		_, ok := selectLivePositionRow(nil, "SUI-USDT")
		assert.False(t, ok)
	})

	t.Run("other instruments are ignored", func(t *testing.T) {
		rows := parseRows(t, `[{"instType":"MARGIN","instId":"ETH-USDT","mgnMode":"cross","posSide":"net","pos":"1.5","tradeId":"1","uTime":"1","cTime":"1"}]`)
		_, ok := selectLivePositionRow(rows, "SUI-USDT")
		assert.False(t, ok)
	})
}

func TestQueryPositionInfoConversion_IncidentLong(t *testing.T) {
	rows := parseRows(t, "["+incidentLongRow+"]")
	row, ok := selectLivePositionRow(rows, "SUI-USDT")
	assert.True(t, ok)

	pos, err := row.toGlobalPosition()
	assert.NoError(t, err)

	// The exact values QueryPositionInfo must now surface instead of zeros —
	// with these, resolveCloseBaseQuantity would have sized the close to
	// 63.4300065 and the #103 "skip + false success" could not have happened.
	assert.Equal(t, "SUIUSDT", pos.Symbol)
	assert.Equal(t, "63.4300065", pos.Base.String())
	assert.Equal(t, "0.7211", pos.AverageCost.String())
	assert.Equal(t, "SUI", pos.BaseCurrency)
	assert.Equal(t, "USDT", pos.QuoteCurrency)
	assert.False(t, pos.Base.IsZero(), "a live position must never be reported as flat")
}

func TestQueryPositionInfoConversion_EmptyTradeIDTolerated(t *testing.T) {
	rows := parseRows(t, `[{"instType":"MARGIN","instId":"SUI-USDT","mgnMode":"cross","posSide":"net","pos":"63.4300065","posCcy":"SUI","avgPx":"0.7211","liab":"-45.78","liabCcy":"USDT","tradeId":"","uTime":"1783972884306","cTime":"1783972884305"}]`)
	row, ok := selectLivePositionRow(rows, "SUI-USDT")
	assert.True(t, ok)

	// QueryPositionInfo replaces an empty REST tradeId with "0" before the
	// conversion; replicate that here and assert the conversion succeeds.
	if row.TradeID == "" {
		row.TradeID = "0"
	}
	pos, err := row.toGlobalPosition()
	assert.NoError(t, err)
	assert.Equal(t, "63.4300065", pos.Base.String())
}
