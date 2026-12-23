;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: MIT

(ns hive-milvus.embed.adapter-query-test
  "What the adapter does with a query template on a host that has none: the
   query is embedded as given, and that is said once per collection."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [hive-addon.host :as host]
            [hive-milvus.embed.adapter :as adapter]
            [taoensso.timbre :as log]))

(deftest a-host-without-templates-is-reported-once-per-collection
  (let [embed  (host/soft 'hive-mcp.no-such-namespace/embed-query @#'adapter/embed-unshaped)
        warned @#'adapter/unshaped-warned
        saved  @warned
        lines  (atom [])
        call   (fn [coll] (try (embed coll :t/v1 "q") (catch Exception _ nil)))]
    (try
      (reset! warned #{})
      (log/with-merged-config
        {:min-level :warn
         :appenders {:println {:enabled? false}
                     :spit    {:enabled? false}
                     ::seen   {:enabled? true
                               :fn (fn [{:keys [level msg_ ?ns-str]}]
                                     (when (= "hive-milvus.embed.adapter" ?ns-str)
                                       (swap! lines conj [level (force msg_)])))}}}
        (dotimes [_ 3] (call "c-a"))
        (call "c-b"))
      (is (= [:warn :warn] (mapv first @lines)))
      (is (str/includes? (second (first @lines)) ":t/v1 NOT applied"))
      (is (= [true true] (mapv #(str/includes? (second %1) %2) @lines ["c-a" "c-b"])))
      (finally (reset! warned saved)))))
