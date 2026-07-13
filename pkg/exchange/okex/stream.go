package okex

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/time/rate"

	"github.com/c9s/bbgo/pkg/exchange/okex/okexapi"
	"github.com/c9s/bbgo/pkg/exchange/retry"
	"github.com/c9s/bbgo/pkg/fixedpoint"
	"github.com/c9s/bbgo/pkg/types"
)

var (
	marketTradeLogLimiter = rate.NewLimiter(rate.Every(time.Minute), 1)
	tradeLogLimiter       = rate.NewLimiter(rate.Every(time.Minute), 1)
	// pingInterval the connection will break automatically if the subscription is not established or data has not been
	// pushed for more than 30 seconds. Therefore, we set it to 20 seconds.
	pingInterval = 20 * time.Second
	// serviceUpgradeReconnectInterval throttles proactive reconnects triggered by OKX
	// `notice` (code 64008) service-upgrade frames. OKX performs an upgrade roughly every
	// 15-20 minutes and only sends the notice ~30s before closing, so at most one proactive
	// reconnect per 30s window is required. This guards against a reconnect storm if the
	// notice is delivered repeatedly.
	serviceUpgradeReconnectInterval = 30 * time.Second
)

type WebsocketOp struct {
	Op   WsEventType `json:"op"`
	Args interface{} `json:"args"`
}

type WebsocketLogin struct {
	Key        string `json:"apiKey"`
	Passphrase string `json:"passphrase"`
	Timestamp  string `json:"timestamp"`
	Sign       string `json:"sign"`
}

//go:generate callbackgen -type Stream -interface
type Stream struct {
	types.StandardStream
	kLineStream *KLineStream

	client          *okexapi.RestClient
	balanceProvider types.ExchangeAccountService

	// reconnectLimiter throttles proactive reconnects triggered by OKX service-upgrade
	// notices. It is per-stream so the public and private streams throttle independently
	// (each receives its own notice on its own connection).
	reconnectLimiter *rate.Limiter

	// public callbacks
	kLineEventCallbacks           []func(candle KLineEvent)
	bookEventCallbacks            []func(book BookEvent)
	accountEventCallbacks         []func(account okexapi.Account)
	orderTradesEventCallbacks     []func(orderTrades []OrderTradeEvent)
	marketTradeEventCallbacks     []func(tradeDetail []MarketTradeEvent)
	positionDetailsEventCallbacks []func(positionDetails []PositionUpdateEvent)
}

func NewStream(client *okexapi.RestClient, balanceProvider types.ExchangeAccountService) *Stream {
	stream := &Stream{
		client:           client,
		balanceProvider:  balanceProvider,
		StandardStream:   types.NewStandardStream(),
		kLineStream:      NewKLineStream(),
		reconnectLimiter: rate.NewLimiter(rate.Every(serviceUpgradeReconnectInterval), 1),
	}

	stream.SetParser(parseWebSocketEvent)
	stream.SetDispatcher(stream.dispatchEvent)
	stream.SetEndpointCreator(stream.createEndpoint)
	stream.SetPingInterval(pingInterval)

	stream.OnBookEvent(stream.handleBookEvent)
	stream.OnAccountEvent(stream.handleAccountEvent)
	stream.OnMarketTradeEvent(stream.handleMarketTradeEvent)
	stream.OnOrderTradesEvent(stream.handleOrderDetailsEvent)
	stream.OnPositionDetailsEvent(stream.handlePositionDetailsEvent)
	stream.OnConnect(stream.handleConnect)
	stream.OnAuth(stream.subscribePrivateChannels(stream.emitBalanceSnapshot))
	stream.kLineStream.OnKLineClosed(stream.EmitKLineClosed)
	stream.kLineStream.OnKLine(stream.EmitKLine)

	return stream
}

func syncSubscriptions(conn *websocket.Conn, subscriptions []types.Subscription, opType WsEventType) error {
	if opType != WsEventTypeUnsubscribe && opType != WsEventTypeSubscribe {
		return fmt.Errorf("unexpected subscription type: %v", opType)
	}

	logger := log.WithField("opType", opType)
	var topics []WebsocketSubscription
	for _, subscription := range subscriptions {
		topic, err := convertSubscription(subscription)
		if err != nil {
			logger.WithError(err).Errorf("convert error, subscription: %+v", subscription)
			return err
		}

		topics = append(topics, topic)
	}

	logger.Infof("%s channels: %+v", opType, topics)
	if err := conn.WriteJSON(WebsocketOp{
		Op:   opType,
		Args: topics,
	}); err != nil {
		logger.WithError(err).Error("failed to send request")
		return err
	}

	return nil
}

func (s *Stream) Unsubscribe() {
	// errors are handled in the syncSubscriptions, so they are skipped here.
	_ = syncSubscriptions(s.StandardStream.Conn, s.StandardStream.Subscriptions, WsEventTypeUnsubscribe)
	s.Resubscribe(func(old []types.Subscription) (new []types.Subscription, err error) {
		// clear the subscriptions
		return []types.Subscription{}, nil
	})

	s.kLineStream.Unsubscribe()
}

func (s *Stream) Connect(ctx context.Context) error {
	if err := s.StandardStream.Connect(ctx); err != nil {
		return fmt.Errorf("failed to connect to standard stream: %w", err)
	}
	if err := s.kLineStream.Connect(ctx); err != nil {
		return fmt.Errorf("failed to connect to kline stream: %w", err)
	}
	return nil
}

func (s *Stream) Subscribe(channel types.Channel, symbol string, options types.SubscribeOptions) {
	if channel == types.KLineChannel {
		s.kLineStream.Subscribe(channel, symbol, options)
	} else {
		s.StandardStream.Subscribe(channel, symbol, options)
	}
}

func subscribe(conn *websocket.Conn, subs []WebsocketSubscription) {
	if len(subs) == 0 {
		return
	}

	log.Infof("subscribing channels: %+v", subs)
	err := conn.WriteJSON(WebsocketOp{
		Op:   "subscribe",
		Args: subs,
	})

	if err != nil {
		log.WithError(err).Error("subscribe error")
	}
}

func (s *Stream) handleConnect() {
	log.Infof("Stream handleConnect")

	if s.PublicOnly {
		var subs []WebsocketSubscription
		for _, subscription := range s.Subscriptions {
			sub, err := convertSubscription(subscription)
			if err != nil {
				log.WithError(err).Errorf("subscription convert error")
				continue
			}

			subs = append(subs, sub)
		}
		subscribe(s.StandardStream.Conn, subs)
	} else {
		// login as private channel
		// sign example:
		// sign=CryptoJS.enc.Base64.Stringify(CryptoJS.HmacSHA256(timestamp +'GET'+'/users/self/verify', secretKey))
		msTimestamp := strconv.FormatFloat(float64(time.Now().UnixNano())/float64(time.Second), 'f', -1, 64)
		payload := msTimestamp + "GET" + "/users/self/verify"
		sign := okexapi.Sign(payload, s.client.Secret)
		op := WebsocketOp{
			Op: "login",
			Args: []WebsocketLogin{
				{
					Key:        s.client.Key,
					Passphrase: s.client.Passphrase,
					Timestamp:  msTimestamp,
					Sign:       sign,
				},
			},
		}

		log.Infof("sending okex login request")
		err := s.Conn.WriteJSON(op)
		if err != nil {
			log.WithError(err).Errorf("can not send login message")
		}
	}
}

func (s *Stream) subscribePrivateChannels(next func()) func() {
	return func() {
		var subs = []WebsocketSubscription{
			{Channel: ChannelAccount},
			{Channel: "orders", InstrumentType: string(okexapi.InstrumentTypeSpot)},
			{Channel: "orders", InstrumentType: string(okexapi.InstrumentTypeMargin)},
			{Channel: "positions", InstrumentType: string(okexapi.InstrumentTypeMargin)},
		}

		log.Infof("subscribing private channels: %+v", subs)
		err := s.Conn.WriteJSON(WebsocketOp{
			Op:   "subscribe",
			Args: subs,
		})
		if err != nil {
			log.WithError(err).Error("private channel subscribe error")
			return
		}
		next()
	}
}

func (s *Stream) emitBalanceSnapshot() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var balancesMap types.BalanceMap
	var err error
	err = retry.GeneralBackoff(ctx, func() error {
		balancesMap, err = s.balanceProvider.QueryAccountBalances(ctx)
		return err
	})
	if err != nil {
		log.WithError(err).Error("no more attempts to retrieve balances")
		return
	}

	s.EmitBalanceSnapshot(balancesMap)
}

func (s *Stream) handleOrderDetailsEvent(orderTrades []OrderTradeEvent) {
	for _, evt := range orderTrades {
		if evt.TradeId != "" {
			trade, err := evt.toGlobalTrade()
			if err != nil {
				if tradeLogLimiter.Allow() {
					log.WithError(err).Errorf("failed to convert global trade")
				}
			} else {
				s.EmitTradeUpdate(trade)
			}
		}

		order, err := orderDetailToGlobal(&evt.OrderDetail)
		if err != nil {
			if tradeLogLimiter.Allow() {
				log.WithError(err).Errorf("failed to convert global order")
			}
		} else {
			s.EmitOrderUpdate(*order)
		}
	}
}

func (e *Stream) QueryAlgoOpenOrders(ctx context.Context, symbol string) (orders []okexapi.AlgoOrder, err error) {
	instrumentID := toLocalSymbol(symbol)

	for {
		if err := queryAlgoOpenOrderLimiter.Wait(ctx); err != nil {
			return nil, fmt.Errorf("query open orders rate limiter wait error: %w", err)
		}

		req := e.client.NewGetAlgoOrdersRequest()
		req.
			InstrumentID(instrumentID)

		params, _ := req.GetQueryParameters()
		log.WithField("symbol", symbol).
			WithField("params", params).
			Debug("Stream#QueryAlgoOpenOrders_start")

		orders, err = req.Do(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to query open orders: %w", err)
		}

		log.WithField("symbol", symbol).
			WithField("openOrders", orders).
			Debug("Stream#QueryAlgoOpenOrders_result")

		orderLen := len(orders)
		// a defensive programming to ensure the length of order response is expected.
		if orderLen > defaultQueryLimit {
			return nil, fmt.Errorf("unexpected open orders length %d", orderLen)
		}

		if orderLen < defaultQueryLimit {
			break
		}

		log.WithField("symbol", symbol).
			WithField("openOrders", orders).
			Debug("Stream#QueryAlgoOpenOrders_retry")
	}

	return orders, err
}

func (e *Stream) QueryOCOAlgoOpenOrders(ctx context.Context, symbol string) (orders []okexapi.AlgoOrder, err error) {
	instrumentID := toLocalSymbol(symbol)

	for {
		if err := queryAlgoOpenOrderLimiter.Wait(ctx); err != nil {
			return nil, fmt.Errorf("query open orders rate limiter wait error: %w", err)
		}

		req := e.client.NewGetOCOAlgoOrdersRequest()
		req.
			InstrumentID(instrumentID)

		params, _ := req.GetQueryParameters()
		log.WithField("symbol", symbol).
			WithField("params", params).
			Debug("Stream#QueryOCOAlgoOpenOrders_start")

		orders, err := req.Do(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to query open orders: %w", err)
		}

		log.WithField("symbol", symbol).
			WithField("openOrders", orders).
			Debug("Stream#QueryOCOAlgoOpenOrders_result")

		orderLen := len(orders)
		// a defensive programming to ensure the length of order response is expected.
		if orderLen > defaultQueryLimit {
			return nil, fmt.Errorf("unexpected open orders length %d", orderLen)
		}

		if orderLen < defaultQueryLimit {
			break
		}

		log.WithField("symbol", symbol).
			WithField("openOrders", orders).
			Debug("Stream#QueryOCOAlgoOpenOrders_retry")
	}

	return orders, err
}

func (s *Stream) handlePositionDetailsEvent(positionDetails []PositionUpdateEvent) {

	for _, positionDetail := range positionDetails {
		position, err := positionDetail.toGlobalPosition()
		if err != nil {
			log.WithError(err).Errorf("error converting position details into positions")
		} else {
			orders, err := s.QueryAlgoOpenOrders(context.Background(), position.Symbol)
			if err != nil {
				log.WithError(err).Error("handlePositionDetailsEvent_QueryAlgoOpenOrders_error")
			}

			time.Sleep(time.Second)

			ocoOrders, err := s.QueryOCOAlgoOpenOrders(context.Background(), position.Symbol)
			if err != nil {
				log.WithError(err).Error("handlePositionDetailsEvent_QueryAlgoOpenOrders_error")
			}

			orders = append(orders, ocoOrders...)

			if len(orders) > 0 {
				algoOrder := orders[0]

				slTriggerPx, err := fixedpoint.NewFromString(algoOrder.SlTriggerPx)
				if err != nil {
					log.WithError(err).Error("handlePositionDetailsEvent_parse_SlTriggerPx_error")
				} else {
					position.SlTriggerPxType = algoOrder.SlTriggerPxType
					position.SlOrdPx = algoOrder.SlOrdPx
					position.SlTriggerPx = &slTriggerPx
				}

				tpTriggerPx, err := fixedpoint.NewFromString(algoOrder.TpTriggerPx)
				if err != nil {
					log.WithError(err).Error("handlePositionDetailsEvent_parse_TpTriggerPx_error")
				} else {
					position.TpTriggerPxType = algoOrder.TpTriggerPxType
					position.TpOrdPx = algoOrder.TpOrdPx
					position.TpTriggerPx = &tpTriggerPx
				}
			}

			log.WithField("position", position).
				WithField("orders", orders).
				Debug("handlePositionDetailsEvent")

			s.EmitPositionUpdate(position)
		}
	}
}

func (s *Stream) handleAccountEvent(account okexapi.Account) {
	balances := toGlobalBalance(&account)
	s.EmitBalanceUpdate(balances)
}

func (s *Stream) handleBookEvent(data BookEvent) {
	book := data.Book()
	switch data.Action {
	case ActionTypeSnapshot:
		s.EmitBookSnapshot(book)
	case ActionTypeUpdate:
		s.EmitBookUpdate(book)
	}
}

func (s *Stream) handleMarketTradeEvent(data []MarketTradeEvent) {
	for _, event := range data {
		trade, err := event.toGlobalTrade()
		if err != nil {
			if marketTradeLogLimiter.Allow() {
				log.WithError(err).Error("failed to convert to market trade")
			}
			continue
		}

		s.EmitMarketTrade(trade)
	}
}

func (s *Stream) createEndpoint(ctx context.Context) (string, error) {
	var url string
	if s.PublicOnly {
		url = okexapi.PublicWebSocketURL
	} else {
		url = okexapi.PrivateWebSocketURL
	}
	return url, nil
}

func (s *Stream) dispatchEvent(e interface{}) {
	switch et := e.(type) {
	case *WebSocketEvent:
		if err := et.IsValid(); err != nil {
			log.Errorf("invalid event: %v", err)
			return
		}

		switch et.Event {
		case WsEventTypeChannelConnCount, WsEventTypeChannelConnCountError:
			log.Infof("okex channel connection count update: event=%s channel=%s connCount=%s connId=%s",
				et.Event, et.ConnChan, et.ConnCount, et.ConnId)

		case WsEventTypeNotice:
			log.Infof("okex notice: code=%s msg=%q connId=%s", et.Code, et.Message, et.ConnId)
			if et.IsServiceUpgradeNotice() {
				s.handleServiceUpgradeNotice()
			}
		}

		if et.IsAuthenticated() {
			s.EmitAuth()
		}

	case *BookEvent:
		// there's "books" for 400 depth and books5 for 5 depth
		if et.channel != ChannelBook5 {
			s.EmitBookEvent(*et)
		}
		s.EmitBookTickerUpdate(et.BookTicker())

	case *okexapi.Account:
		s.EmitAccountEvent(*et)

	case []OrderTradeEvent:
		s.EmitOrderTradesEvent(et)

	case []MarketTradeEvent:
		s.EmitMarketTradeEvent(et)

	case []PositionUpdateEvent:
		s.EmitPositionDetailsEvent(et)
	}
}

// handleServiceUpgradeNotice proactively reconnects the stream when OKX signals an upcoming
// service upgrade (notice code 64008). OKX sends this ~30s before it force-closes the
// connection (close 1006); reconnecting now lets the existing StandardStream reconnector
// dial a fresh connection and re-subscribe ahead of the server-side close, avoiding the
// kline gap that would otherwise appear during the post-close reconnect cool-down.
//
// This is safe against reconnect storms because:
//   - StandardStream.Reconnect() only signals a buffered(1) channel with a non-blocking
//     send, so repeated calls while a reconnect is already pending are coalesced/dropped.
//   - reconnectLimiter additionally caps proactive reconnects to one per
//     serviceUpgradeReconnectInterval, so a burst of notices cannot trigger repeated
//     reconnects.
//
// It also does not conflict with the existing 20s ping keep-alive or handleConnect
// re-subscription: those continue to run normally, and handleConnect performs the
// re-subscription on the new connection this reconnect creates.
func (s *Stream) handleServiceUpgradeNotice() {
	if s.reconnectLimiter != nil && !s.reconnectLimiter.Allow() {
		log.Warnf("okex service-upgrade notice (code %s) received but a proactive reconnect was already triggered recently; skipping to avoid reconnect storm", okexServiceUpgradeNoticeCode)
		return
	}

	log.Warnf("okex service-upgrade notice (code %s) received; proactively reconnecting before the server closes the connection", okexServiceUpgradeNoticeCode)
	s.Reconnect()
}
