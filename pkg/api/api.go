package api

import (
	"context"
	"io/ioutil"
	"net/http"

	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/gorilla/handlers"
	"github.com/gorilla/mux"

	"github.com/nats-io/nats.go"

	"github.com/jattschneider/push-gateway/pkg/message"
	"github.com/spf13/viper"
)

// NewLogger constructs a logger.
func NewLogger() *zap.Logger {
	logger, _ := zap.NewProduction()
	//defer logger.Sync()
	//	logger.Info("failed to fetch URL",
	// Structured context as strongly typed Field values.
	//zap.String("url", url),
	//zap.Int("attempt", 3),
	//zap.Duration("backoff", time.Second),
	//)
	logger.Info("NewLogger")
	return logger
}

// NewMessagePublisher constructs a message publisher.
func NewMessagePublisher(logger *zap.Logger, nc *nats.Conn) message.Publisher {
	logger.Info("NewMessagePublisher")
	return message.NewPublisher(nc)
}

// NewMux constructs an HTTP mux.
func NewMux(lc fx.Lifecycle, logger *zap.Logger) *mux.Router {
	logger.Info("NewMux")

	addr := viper.GetString("address")

	mux := mux.NewRouter()
	server := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			logger.Info("Starting HTTP server", zap.String("addr", addr))
			go server.ListenAndServe()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			defer logger.Sync()
			return server.Shutdown(ctx)
		},
	})

	return mux
}

func NewNATS(lc fx.Lifecycle, logger *zap.Logger) *nats.Conn {
	logger.Info("NewNATS")

	nc, err := nats.Connect(viper.GetString("nats-url"))
	if err != nil {
		logger.Fatal(err.Error())
	}

	lc.Append(fx.Hook{
		// OnStart: func(context.Context) error {
		// 	return nil
		// },
		OnStop: func(ctx context.Context) error {
			logger.Info("Closing NATS")
			nc.Close()
			return nil
		},
	})

	return nc
}

// Routes mounts our HTTP handler on the mux.
func Routes(mux *mux.Router, logger *zap.Logger, publisher message.Publisher) {
	mux.Use(CORS())
	mux.Handle("/api/v1/messages/{subject}", Logging(logger, PushHandler(logger, publisher))).Methods(http.MethodPost)
}

// Run bootstraps server's API
func Run() {
	app := fx.New(
		fx.Provide(
			NewLogger,
			NewNATS,
			NewMessagePublisher,
			NewMux,
		),
		fx.Invoke(Routes),
	)

	app.Run()
}

func CORS() func(http.Handler) http.Handler {
	return handlers.CORS(
		handlers.AllowedHeaders([]string{"content-type"}),
		handlers.AllowedOrigins([]string{"*"}),
		handlers.AllowCredentials(),
	)
}

func Logging(logger *zap.Logger, h http.Handler) http.Handler {
	return loggingHandler{logger, h}
}

func PushHandler(logger *zap.Logger, publisher message.Publisher) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		logger.Info("Got a Push Message Request.")
		vars := mux.Vars(r)
		subject, ok := vars["subject"]

		if !ok || len(subject) == 0 {
			logger.Info("Missing subject.")
			w.WriteHeader(http.StatusBadRequest)
		}

		data, err := ioutil.ReadAll(r.Body)
		if err != nil {
			logger.Error(err.Error())
			w.WriteHeader(http.StatusInternalServerError)
		}

		logger.Info("Pushing message", zap.String("subject", subject), zap.ByteString("data", data))

		if err := publisher.Publish(subject, data); err != nil {
			logger.Error(err.Error())
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
}

type loggingHandler struct {
	logger  *zap.Logger
	handler http.Handler
}

func (h loggingHandler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	h.handler.ServeHTTP(w, req)
	method := req.Method
	url := *req.URL
	referer := req.Referer()
	agent := req.UserAgent()
	h.logger.Info("Got Request", zap.String("method", method), zap.String("url", url.String()), zap.String("agent", agent), zap.String("referer", referer))
}

// func  (s *Server) SubscribeNats() {
// 	nc, err := NewNatsConn()
// 	if err != nil {
// 		fmt.Println(err)
// 	}

// 	defer nc.Close()

// 	wg := sync.WaitGroup{}
// 	wg.Add(3)

// 	if _, err := nc.QueueSubscribe("updates.*", "worker", func(m *nats.Msg) {
// 		fmt.Println(m.Subject, string(m.Data))
// 		wg.Done()
// 	}); err != nil {
// 		fmt.Println(err)
// 	}

// 	if err := nc.Publish("updates.orders", []byte("All is Well orders")); err != nil {
// 		fmt.Println(err)
// 	}
// 	if err := nc.Publish("updates.billings", []byte("All is Well billings")); err != nil {
// 		fmt.Println(err)
// 	}
// 	if err := nc.Publish("updates.returns", []byte("All is Well returns")); err != nil {
// 		fmt.Println(err)
// 	}

// 	wg.Wait()
// }
