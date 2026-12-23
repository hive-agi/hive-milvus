;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: MIT

(ns hive-milvus.store.search.query-template-test
  "`:query-template` is an opt of ONE search: it reaches the embedder for that
   query, no search without it is touched, and no written entry ever is."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-dsl.result :as r]
            [hive-milvus.embed.port :as port]
            [hive-milvus.fake-milvus :as fake-milvus]
            [hive-milvus.store :as store]
            [hive-milvus.store.search.boundary :as b]
            [hive-milvus.store.search.target :as tgt]
            [hive-milvus.store.space :as mspace]
            [hive-spi.embeddings.space :as space]
            [hive-spi.memory.ports :as ports]))

(def ^:private coll fake-milvus/collection)
(def ^:private v (vec (repeat 768 0.1)))

(defrecord PlainEmbedder [calls]
  port/IEmbedder
  (-embed-entry [_ _ _ content] (swap! calls conj [:document content]) (r/ok v))
  (-embed-text [_ _ text] (swap! calls conj [:query text]) v)
  (-routing-for-type [_ _] {:collection-name coll :dimension 768 :max-tokens 2048 :provider-key :fake})
  (-routing-for-type+size [this t _] (port/-routing-for-type this t))
  (-no-embed-type? [_ _] false)
  (-collection-names [_] [coll])
  (-dimension-for-collection [_ _] 768)
  (-configured-collection-names [_] [coll])
  (-provider-available-for? [_ _] true)
  (-collection-backed? [_ _] true))

(defrecord TemplateEmbedder [calls]
  port/IEmbedder
  (-embed-entry [_ _ _ content] (swap! calls conj [:document content]) (r/ok v))
  (-embed-text [_ _ text] (swap! calls conj [:query text]) v)
  (-routing-for-type [_ _] {:collection-name coll :dimension 768 :max-tokens 2048 :provider-key :fake})
  (-routing-for-type+size [this t _] (port/-routing-for-type this t))
  (-no-embed-type? [_ _] false)
  (-collection-names [_] [coll])
  (-dimension-for-collection [_ _] 768)
  (-configured-collection-names [_] [coll])
  (-provider-available-for? [_ _] true)
  (-collection-backed? [_ _] true)
  port/IEmbedderQuery
  (-embed-query [_ _ template text] (swap! calls conj [:shaped-query template text]) v))

(defn- calls-of
  "What the embedder MAKE builds was asked while (F store) ran on a fresh fake
   Milvus."
  [make f]
  (let [restore! (fake-milvus/install!)
        calls    (atom [])]
    (try
      (port/set-embedder! (make calls))
      (f (store/create-store))
      @calls
      (finally (restore!)))))

(def ^:private entry
  {:id "e1" :type "note" :content "the stored text" :tags ["t"] :project-id "p"})

(defn- write-and-search [opts]
  (fn [s]
    (ports/add-entry! s entry)
    (ports/search-similar s "q" (merge {:limit 3 :type "note"} opts))
    (ports/update-entry! s "e1" {:content "the stored text, edited"})))

(deftest a-search-without-the-opt-embeds-the-text-as-given
  (let [today (calls-of ->PlainEmbedder (write-and-search {}))]
    (is (= [[:query "q"]] (filterv (comp #{:query :shaped-query} first) today)))
    (is (= today (calls-of ->TemplateEmbedder (write-and-search {}))))
    (is (= today (calls-of ->TemplateEmbedder (write-and-search {:query-template nil}))))))

(deftest the-opt-reaches-the-embedder-of-that-query-only
  (let [asked (calls-of ->TemplateEmbedder
                        (fn [s]
                          ((write-and-search {:query-template :t/v1}) s)
                          (ports/search-similar s "carto or hint" {:limit 3 :type "note"})))]
    (is (= [[:shaped-query :t/v1 "q"] [:query "carto or hint"]]
           (filterv (comp #{:query :shaped-query} first) asked)))))

(deftest written-entries-are-embedded-the-same-with-the-opt-and-without
  (let [documents (fn [opts] (filterv (comp #{:document} first)
                                      (calls-of ->TemplateEmbedder (write-and-search opts))))]
    (is (= [[:document "the stored text"] [:document "the stored text, edited"]]
           (documents {})))
    (is (= (documents {}) (documents {:query-template :t/v1})))))

(deftest an-embedder-that-knows-no-templates-gets-the-text-as-given
  (is (= [[:query "q"]]
         (filterv (comp #{:query :shaped-query} first)
                  (calls-of ->PlainEmbedder (write-and-search {:query-template :t/v1}))))))

(deftest the-width-guard-holds-for-a-shaped-query
  (let [prev (port/current)]
    (try
      (port/set-embedder! (->TemplateEmbedder (atom [])))
      (is (= :embedder/dim-mismatch
             (:error (b/-embed (b/collection-embedder :t/v1)
                               (tgt/->target "hive_mcp_memory_2560d" :new) "q"))))
      (finally (port/set-embedder! prev)))))

(deftest a-collection-stamped-before-the-switch-is-admitted
  (let [s     {:provider :ollama :model "qwen3-embedding:4b" :digest "sha256:aaa"
               :dimension 2560 :query-template-rev "raw" :doc-serializer-rev "memory-to-document/1"}
        s     (mspace/space-for-collection s)
        stamp (mspace/properties->stamp (mspace/stamp->properties s))]
    (is (= :stamped (:verdict (mspace/admit! "hive_mcp_memory_2560d" s stamp))))
    (is (= (space/space-id s) (:embed-space-id stamp)))
    (testing "a host that put the query template into the space would be refused"
      (is (thrown? clojure.lang.ExceptionInfo
                   (mspace/admit! "hive_mcp_memory_2560d"
                                  (assoc s :query-template-rev "qwen3-retrieval-v1") stamp))))))
