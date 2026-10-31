(ns hive-milvus.store.fake-conformance-test
  "Every hive-spi memory conformance case the in-memory fake client can
   honour, run against a real MilvusMemoryStore over that fake
   (`hive-milvus.fake-milvus`): no live Milvus, no redefined vars, so it runs
   in the normal `--skip-meta :live` CI job.

   `fake-cases` are run and must pass. `fake-gaps` names each remaining case
   and what the fake does not model; those run against a live Milvus in
   `hive-milvus.memory-conformance-test`. Every id in
   `hive-spi.memory.conformance/case-ids` must sit in exactly one of the two,
   so a hive-spi bump that adds a case fails here until it is classified."
  (:require [clojure.set :as set]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [hive-milvus.fake-milvus :as fake]
            [hive-milvus.store :as store]
            [hive-milvus.test-isolation :as iso]
            [hive-spi.memory.conformance :as conformance]))

(def fake-cases
  "Case ids that pass over the fake client."
  #{:connected-is-boolean :health-check-shape :store-status-shape
    :add-returns-id :add-generates-id :add-get-roundtrip :get-unknown-is-nil
    :update-merges :write-returns-honour-contract :update-unknown-is-absent
    :delete-unknown-is-true :delete-then-get-is-nil :delete-unknown-does-not-throw
    :add-delete-count-invariant
    :query-limit :query-order-by-desc :query-order-by-asc
    :find-duplicate-hit
    :supports-semantic-search-is-boolean :search-similar-contract
    :search-similar-blank-query :search-similar-honours-limit
    :search-similar-honours-filters :search-similar-skips-deleted
    :analytics :metadata-write :batch :routing :liveness})

(def fake-gaps
  "Case id -> what the fake client does not model."
  {:query-by-type                     "scalar filter expressions are not evaluated"
   :query-by-project-id               "scalar filter expressions are not evaluated"
   :query-by-project-ids              "scalar filter expressions are not evaluated"
   :query-tags-and                    "scalar filter expressions are not evaluated"
   :query-exclude-tags                "scalar filter expressions are not evaluated"
   :query-excludes-expired-by-default "scalar filter expressions are not evaluated"
   :query-output-fields               "output-field projection is not applied"
   :cleanup-expired                   "scalar filter expressions are not evaluated"
   :entries-expiring-soon             "scalar filter expressions are not evaluated"
   :find-duplicate-miss               "scalar filter expressions are not evaluated"
   :staleness                         "scalar filter expressions are not evaluated"
   :embed-text                        "no vector search"
   :search-similar-empty-store        "no vector search: the read fails instead of answering []"
   :count                             "no count(*) aggregation"
   :scan                              "no count(*) aggregation"
   :page                              "rows come back unordered, so keyset paging refuses them"
   :reset-empties                     "reset drops the collection and the fake does not recreate it"
   :batch-delete                      "the store does not offer the batch-delete role"
   :temporal                          "the store does not offer the temporal role"
   :disconnect-then-connect           "needs a :connect-config naming a reachable server"
   :search-similar-degraded-reason    "opt-in case, not opted in"
   :seal-ready                        "opt-in case, not opted in"})

(def ^:private restore (atom nil))

(use-fixtures :once
  (fn [f]
    (reset! restore (fake/install!))
    (try (f) (finally (@restore)))))

(use-fixtures :each iso/isolate-resilience)

(defn- fake-store
  "A MilvusMemoryStore over a fresh in-memory client."
  []
  (@restore)
  (reset! restore (fake/install!))
  (store/create-store {:collection-name fake/collection}))

(deftest every-case-is-classified-once
  (let [all  (set conformance/case-ids)
        gaps (set (keys fake-gaps))]
    (is (seq all) "the suite lists its cases")
    (is (empty? (set/intersection fake-cases gaps)) "no case is both run and a gap")
    (is (= #{} (set/difference all fake-cases gaps)) "every case is classified")
    (is (= #{} (set/difference (set/union fake-cases gaps) all)) "no stale ids")))

(deftest milvus-over-the-fake-honours-the-conformance-suite
  (doseq [id (sort fake-cases)]
    (testing (name id)
      (is (= :ran (conformance/run-case fake-store {} id)) (str id)))))
