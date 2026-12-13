(ns hato.component.client-test
  (:require [babashka.json :as json]
            [clojure.core.match :refer [match]]
            [clojure.test :refer [deftest use-fixtures testing is]]
            [com.stuartsierra.component :as component]
            [hato.component :as http-client]
            [matcher-combinators.test :refer [match?]]
            [utility-belt.component.jetty :as http-server]))

(def request-log (atom []))

(defn handler
  [{:keys [request-method uri] :as req}]
  (let [{:keys [body] :as req} (update req :body (fnil slurp nil))]
    (swap! request-log conj req)
    (condp = [request-method uri]
      [:get "/"] {:status 200
                  :body "hello"}

      [:get "/foo/bar/baz"] {:status 200
                             :headers {"content-type" "application/json"}
                             :body (json/write-str {:yes "it's here"})}

      [:post "/echo/post"] {:status 201
                            :headers {"content-type" "application/json"}
                            :body (json/write-str {:input (json/read-str body)})}

      :else {:status 404
             :body "not found"})))

(defn make-system []
  (->
   {:server (http-server/create {:config {:port 23456}
                                 :handler handler})

    :client (component/using
             (http-client/create {:service "test"
                                  :url "http://0.0.0.0:23456"})

             [:server])}

   (component/map->SystemMap)))

(def sys (atom nil))

(use-fixtures :once (fn [test]
                      (reset! request-log [])
                      (reset! sys (component/start (make-system)))
                      (test)
                      (swap! sys component/stop)))

(deftest smoke-test
  (testing "it makes request"
    (is (match? {:status 200
                 :success? true
                 :body "hello"}
                (http-client/request (-> @sys :client) {:endpoint "/" :method :get}))))

  (testing "json is parsed on read"
    (is (match? {:status 200
                 :success? true
                 :body {:yes "it's here"}}
                (http-client/request (-> @sys :client) {:endpoint ["foo" "bar" "baz"]
                                                        :method :get}))))

  (testing "posting"

    (is (match? {:status 201
                 :success? true
                 :body {:input {:the "body"}}}
                (http-client/request (-> @sys :client) {:endpoint "/echo/post"
                                                        :body {:the "body"}
                                                        :method :post})))))
