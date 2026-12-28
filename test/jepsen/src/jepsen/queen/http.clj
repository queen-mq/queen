(ns jepsen.queen.http
  "A small JSON-over-HTTP/1.1 client for Queen, on java.net.http. One
  HttpClient per Jepsen client, so a crashed client drops its connections.

  `request!` never retries. It returns {:status s, :body parsed-json}, with
  :served the raft group or sub-cluster that answered when the broker names
  one (the x-queen-sub-cluster / x-queen-group headers) and :incomplete? true
  when the answer says that it lacks a part (x-queen-incomplete), or throws
  ex-info whose :type says whether the request can have reached the server:

    ::refused  the TCP connection was never established (definite: not sent)
    ::timeout  no answer within the request timeout (indefinite)
    ::io       the connection broke mid-request (indefinite)"
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [jepsen.control.net :as cn])
  (:import (java.io IOException)
           (java.net ConnectException URI)
           (java.net.http HttpClient
                          HttpClient$Version
                          HttpConnectTimeoutException
                          HttpRequest
                          HttpRequest$Builder
                          HttpRequest$BodyPublishers
                          HttpResponse$BodyHandlers
                          HttpTimeoutException)
           (java.time Duration)))

(def settle-s
  "Seconds after its last op was sent until nothing of a test can still
  commit. A client gives an op up after 10 s; the broker works on it for 30
  (QUEEN_STMT_TIMEOUT_MS), and what a step across namespaces left prepared is
  finished by the resolver 5 s after that, in rounds of a second with 3 s each
  (nsroute.rs: STEP_GRACE, RESOLVE_EVERY, RESOLVE_BUDGET): 39 s, and some room.

  A workload whose final reads must agree on every node, or show a transaction
  whole, has it as :settle-s: such a read is one fetch after another, and a
  transaction nobody was answered about may land between two of them
  (mv-txnelle-packet, 2026-12-22: sent at 296.6 s while packets were lost, it
  landed after 320 s, and two of twelve reads did not have it)."
  45)

(def http-port
  "The broker's HTTP port on every node: 6632. QUEEN_JEPSEN_HTTP_PORT moves it,
  for a smoke run of a client against a scratch broker on a laptop."
  (or (some-> (System/getenv "QUEEN_JEPSEN_HTTP_PORT") parse-long)
      6632))

(defonce ^{:doc "The port clients use: http-port, or the embedded proxy's port with
  --via-proxy (set by jepsen.queen.core when it builds the test)."}
  client-port
  (atom http-port))

(defonce ^{:doc "Headers every request to the client port carries (--via-proxy: the
  API key)."}
  client-headers
  (atom {}))

(def node-ports
  "QUEEN_JEPSEN_NODE_PORTS=n1=16651,n2=16652,...: for a smoke run of the
  harness against several scratch brokers on one laptop, each node name is
  127.0.0.1 and its own port. Unset on a rig."
  (some->> (System/getenv "QUEEN_JEPSEN_NODE_PORTS")
           (#(str/split % #","))
           (remove str/blank?)
           (map #(str/split % #"=" 2))
           (into {} (map (fn [[n p]] [(str/trim n) (parse-long (str/trim p))])))))

(defn base-url
  "The URL clients use on a node: http://<private ip>:<client port>. The
  bare broker unless --via-proxy, then the embedded proxy."
  [node]
  (if-let [p (get node-ports node)]
    (str "http://127.0.0.1:" p)
    (str "http://" (cn/ip node) ":" @client-port)))

(defn broker-url
  "http://<private ip>:6632, the bare broker, whatever clients use: for
  health, membership, link and metrics calls the harness makes itself."
  [node]
  (if-let [p (get node-ports node)]
    (str "http://127.0.0.1:" p)
    (str "http://" (cn/ip node) ":" http-port)))

(defn client
  "A fresh HTTP/1.1 client with its own connection pool."
  ^HttpClient []
  (-> (HttpClient/newBuilder)
      (.version HttpClient$Version/HTTP_1_1)
      (.connectTimeout (Duration/ofMillis 2000))
      (.build)))

(defn- parse-body
  [^String s]
  (if (or (nil? s) (= "" s))
    nil
    (try (json/read-str s :key-fn keyword)
         (catch Exception _ s))))

(defn- root-cause
  [^Throwable t]
  (loop [t t]
    (if-let [c (.getCause t)]
      (if (identical? c t) t (recur c))
      t)))

(defn served
  "The raft group that served an answer, as the broker names it: the
  sub-cluster with sub-clusters (x-queen-sub-cluster), else the group
  (x-queen-group); nil when no one group served it (none, or a call cut
  over several)."
  [^java.net.http.HttpResponse resp]
  (let [h (.headers resp)
        v (or (.orElse (.firstValue h "x-queen-sub-cluster") nil)
              (.orElse (.firstValue h "x-queen-group") nil))]
    (when v (parse-long (str/trim v)))))

(defn request!
  "Sends one request (method :get, :post, :put or :delete; body a Clojure
  value encoded as JSON, or nil), with the `headers` map's name/value pairs
  when given. See the namespace doc for the result and the exceptions."
  ([c method url body timeout-ms]
   (request! c method url body timeout-ms nil))
  ([^HttpClient c method url body timeout-ms headers]
  (let [b (-> (HttpRequest/newBuilder (URI/create url))
              (.timeout (Duration/ofMillis (long timeout-ms)))
              (.header "Content-Type" "application/json"))
        ; The client port's own headers (the proxy's API key) go only to
        ; the client port: the bare broker never sees a credential.
        dflt (when (and (not= @client-port http-port)
                        (str/includes? (str url) (str ":" @client-port "/")))
               @client-headers)
        b (reduce-kv (fn [^HttpRequest$Builder b k v] (.header b (str k) (str v))) b
                     (merge dflt headers))
        b (case method
            :get    (.GET b)
            :delete (.DELETE b)
            :post   (.POST b (HttpRequest$BodyPublishers/ofString
                               (json/write-str body)))
            :put    (.PUT b (HttpRequest$BodyPublishers/ofString
                              (json/write-str body))))
        req (.build b)]
    (try
      (let [resp (.send c req (HttpResponse$BodyHandlers/ofString))]
        (cond-> {:status (.statusCode resp)
                 :body   (parse-body (.body resp))}
          (served resp) (assoc :served (served resp))
          (= "true" (.orElse (.firstValue (.headers resp) "x-queen-incomplete") nil))
          (assoc :incomplete? true)))
      (catch HttpConnectTimeoutException e
        (throw (ex-info "connect timeout" {:type ::refused, :msg (str e)})))
      (catch HttpTimeoutException e
        (throw (ex-info "request timeout" {:type ::timeout, :msg (str e)})))
      (catch ConnectException e
        (throw (ex-info "connection refused" {:type ::refused, :msg (str e)})))
      (catch IOException e
        (if (instance? ConnectException (root-cause e))
          (throw (ex-info "connection refused" {:type ::refused
                                                :msg (str (root-cause e))}))
          (throw (ex-info "io error" {:type ::io, :msg (str e)}))))))))

(defn health
  "GET /health of a node: the parsed body (also on 503 settling), or nil."
  [^HttpClient c node timeout-ms]
  (try (:body (request! c :get (str (broker-url node) "/health") nil timeout-ms))
       (catch clojure.lang.ExceptionInfo _ nil)))
