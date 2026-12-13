(ns hato.component
  "Generic JSON-over-HTTP client component, wrapping hato.

  One instance per upstream service. It holds a `java.net.http.HttpClient`, so
  connections are pooled and kept alive across requests rather than rebuilt per
  call, and it carries whatever that service needs on every request - base URL,
  default headers, timeouts.

  **It never throws.** Every call returns `{:success? :status :headers :body}`,
  including transport failures, where `:status` is nil and `:error` carries the
  exception. Callers branch on `:success?` rather than wrapping anything in
  try/catch. That is deliberate: an upstream returning 404 is an outcome, not an
  exceptional condition, and the alternative is every call site re-deriving the
  same handling.

  `:config` is an opaque map handed back untouched, for the per-service settings
  a caller needs alongside the connection - OAuth client ids, application ids
  and so on. The client itself never reads it."
  (:require
   [babashka.json :as json]
   [clojure.string :as str]
   [hato.client :as hato]
   [mokujin.log :as log]
   [net.modulolotus.truegrit.retry :as retry]
   [utility-belt.component :as util.component]
   [utility-belt.concurrent :as util.concurrent])
  (:import
   (java.io InputStream)))

(defprotocol HTTPClient
  :extend-via-metadata true
  (request [this opts]
    "Make a request. `opts`:

    - `:endpoint`      path, either a string (`\"/api/user\"`) or a vector of
                       segments (`[\"api\" \"user\" id]`), joined with `/`
    - `:method`        `:get` (the default), `:post`, `:put`, `:patch`, `:delete`
    - `:body`          a map, sent as a JSON request body
    - `:form-params`   a map, sent form-encoded
    - `:query-params`  a map, appended to the URL
    - `:headers`       merged over the client's default headers
    - `:options`       passed through to hato untouched - `:basic-auth`,
                       `:oauth-token` and anything else it understands
    - `:retry`         a `net.modulolotus.truegrit.retry` config map, e.g.
                       `{:max-attempts 3 :wait-duration 500}`"))

(defn- ->path
  "Join an endpoint into a path. Segments are joined with a single `/` however
  they are spelled, so callers do not have to think about leading slashes.

  Segments are *not* URL-encoded - a segment carrying a `/` or a `?` will change
  the path. Encode before passing it in if it could."
  [endpoint]
  (->> (if (sequential? endpoint) endpoint [endpoint])
       (map #(str/replace (str %) #"^/+|/+$" ""))
       (remove str/blank?)
       (str/join "/")
       (str "/")))

(defn- json-response?
  [headers]
  (boolean (some-> (get headers "content-type") str/lower-case (str/includes? "json"))))

(defn- decode-body
  "Parse a JSON body, tolerantly.

  hato can coerce with `:as :json`, but it throws on an empty or malformed body -
  and an upstream that has just returned 500 is exactly when the body is least
  likely to be JSON. A response that cannot be parsed comes back as the raw
  string instead, which is more useful in a log than a parse exception."
  [{:keys [headers body]}]
  (cond
    (instance? InputStream body) (slurp body)

    (and (string? body) (not (str/blank? body)) (json-response? headers))
    (try
      (json/read-str body)
      (catch Exception _
        body))

    :else body))

(defn- retryable?
  "Retry a transport failure or a 5xx. A 4xx is the caller's fault and will not
  get better by being asked again."
  [{:keys [status success?]}]
  (and (not success?)
       (or (nil? status) (<= 500 status))))

(defn- send-once
  [{:keys [http-client service] :as this}
   {:keys [method endpoint] :as opts}]
  {:pre [method endpoint]}
  (let [url (str (:url this) (:prefix this) (->path endpoint))
        req (cond-> {:http-client http-client
                     :url url
                     :method method
                     :headers (merge (:default-headers this) (:headers opts))
                     :timeout (:request-timeout-ms this)
                     ;; we report failure in the return value instead
                     :throw-exceptions? false}
              (:query-params opts) (assoc :query-params (:query-params opts))
              (:form-params opts) (assoc :form-params (:form-params opts))
              (:body opts) (assoc :body (json/write-str (:body opts)) :content-type :json)
              :always (merge (:options this) (:options opts)))]
    (try
      (let [{:keys [status headers] :as response} (hato/request req)]
        {:success? (<= 200 status 299)
         :status status
         :headers headers
         :body (decode-body response)})
      (catch Exception e
        (log/with-context {:service service :url url :method (name (or method :get))}
          (log/error e "http request failed"))
        {:success? false
         :status nil
         :headers nil
         :body nil
         :error e}))))

(defn- send-with-retry
  [{:keys [service] :as this} {:keys [retry] :as opts}]
  (if retry
    (let [config (merge {:retry-on-result retryable?
                         ;; hand back the last response rather than throwing -
                         ;; the contract is the same with retries as without
                         :fail-after-max-attempts? false}
                        retry)
          attempt (retry/wrap #(send-once this opts)
                              (retry/retry (str service "-http") config))]
      (attempt))
    (send-once this opts)))

(defn create
  "Build a client for one upstream service.

  `:url` is the only thing required - the scheme, host and port of the upstream,
  whole. Everything else has a sensible default:

  ```clojure
  (create {:service \"fusionauth\"
           :url \"https://auth.app.localhost\"
           :default-headers {\"authorization\" api-key}
           :config {:application-id app-id}})
  ```"
  [{:keys [url service prefix config default-headers options
           connect-timeout-ms request-timeout-ms]
    :or {service "http"
         prefix ""
         options {}
         connect-timeout-ms 10000
         request-timeout-ms 10000}}]
  {:pre [(not-empty url)]}
  (util.component/map->component {:init {:service service
                                         :url url
                                         :prefix prefix
                                         :config config
                                         :default-headers default-headers
                                         :options options
                                         :connect-timeout-ms connect-timeout-ms
                                         :request-timeout-ms request-timeout-ms}
                                  :start (fn start' [this]
                                           (if (:http-client this)
                                             this
                                             (let [executor (util.concurrent/make-task-pool {:name (str "client-" service)
                                                                                             :virtual-threads? true})
                                                   http-client (hato/build-http-client {:connect-timeout (:connect-timeout-ms this)
                                                                                        :redirect-policy :normal
                                                                                        :executor executor})]
                                               (log/infof "%s http-client starting url=%s" service (:url this))
                                               (assoc this :http-client http-client))))

                                  :stop (fn stop' [this]
                                          ;; java.net.http.HttpClient has no close - dropping the reference is
                                          ;; all there is to do
                                          (assoc this :http-client nil))

                                  ::request (fn request' [this opts]
                                              (send-with-retry this opts))}))
