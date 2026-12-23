(ns hive-milvus.store.entries
  "Core entry CRUD, query, search, expiry, and status helpers."
  (:require [hive-milvus.store.deref :as d]
            [hive-milvus.embed.port :as port]
            [hive-milvus.resilience.retry :refer [resilient resilient-within]]
            [hive-milvus.store.index :as index]
            [hive-milvus.store.lookup :as lookup]
            [hive-milvus.store.query :as query]
            [hive-milvus.store.routing :as routing]
            [hive-milvus.store.schema :as schema]
            [milvus-clj.api :as milvus]
            [hive-spi.memory.ports :as ports]
            [clojure.string :as str]
            [taoensso.timbre :as log]
            [hive-milvus.relocate.enumerate :as enumerate]
            [hive-milvus.relocate.pipeline :as reloc-pipeline]
            [hive-dsl.result :as r]
            [hive-milvus.store.search.pipeline :as search-pipeline]
            [hive-milvus.store.search.target :as search-target]
            [hive-milvus.store.search.boundary :as search-boundary]
            [malli.core :as m]
            [hive-milvus.failure :as failure]
            [hive-milvus.embedder :as embedder]
            [hive-milvus.store.guard :as guard]
            [hive-milvus.resilience.budget :as budget]
            [hive-milvus.store.write :as write]))

(defn- apply-order-by
  [entries order-by]
  (if-let [[field direction] order-by]
    (let [cmp (if (= direction :desc)
                #(compare %2 %1)
                compare)]
      (vec (sort-by field cmp entries)))
    entries))

(defn scan-ids
  "Every entry id across the collections this store reads, each once; expired
   ones only with :include-expired?. :timeout-ms bounds each Milvus call of the
   walk (default: scaled to the page). :consistency is :strict (default) or
   :snapshot-of-stable-rows, the walk check of
   `hive-milvus.relocate.enumerate/collect-ids`: the latter guarantees every
   row present for the whole walk and refuses a shortfall that churn does not
   explain. Raises rather than truncating. The result's metadata is
   {:consistency :complete? :walks}, where :walks holds one report per
   collection (counts before/after, and the tolerance in the stable mode),
   and :complete? is true only when every walk was strict."
  [config-atom {:keys [include-expired? timeout-ms consistency]}]
  (let [base  (schema/build-filter-expr {:include-expired? include-expired?})
        opts  (cond-> {}
                timeout-ms  (assoc :timeout-ms timeout-ms)
                consistency (assoc :consistency consistency))
        walks (mapv #(enumerate/all-ids % base opts) (lookup/known-collections config-atom))
        reps  (mapv meta walks)]
    (with-meta (into [] (comp cat (distinct)) walks)
      {:consistency (or consistency :strict)
       :complete?   (if (every? #(true? (:complete? %)) reps) true :stable-rows)
       :walks       reps})))

(def add-entry!
  "Write an entry under the write time budget; refuse oversize before embedding."
  write/add-entry!)

(def default-batch-records
  "Records per milvus upsert in `add-entries!` unless the store config
   carries :batch-records."
  256)

(defn- group-by-collection
  "[[collection-info [[input-index entry] ...]] ...] in first-seen order."
  [entries]
  (let [indexed (map-indexed vector entries)
        groups  (group-by #(:collection-name (routing/coll-for-entry (second %))) indexed)]
    (->> groups
         (map (fn [[coll ies]]
                [(routing/coll-for-entry (second (first ies))) ies]))
         (sort-by #(ffirst (second %)))
         vec)))

(defn- embed-failure
  "The add-entry! failure map for an entry whose embedding failed."
  [res id]
  {:success? false :error (:error res) :id id
   :errors [(str "embed failed: " (name (:error res)))]})

(defn- write-chunk!
  "Embed and upsert one chunk of [index entry] pairs bound for COLL. Returns
   {index result}. An entry that does not fit the schema is refused before
   embedding (`guard/refusal`) and answers only for itself; an embed error,
   an empty or nil vector included (`embedder/usable-embedding`), answers only
   its own entry and is never part of the upsert; an upsert that refuses
   the chunk answers every remaining entry of the chunk with the failure."
  [config-atom coll ies]
  (let [es      (mapv second ies)
        probes  (mapv schema/entry->scalars es)
        ids     (mapv #(or (:id %1) (:id %2)) es probes)
        es      (mapv #(assoc %1 :id %2) es ids)
        refused (mapv #(some-> (guard/refusal %1) (assoc :id %2)) probes ids)
        fit     (filterv #(nil? (refused %)) (range (count es)))
        embs    (when (seq fit) (embedder/embed-for-entries (mapv es fit) coll))
        emb-of  (zipmap fit (map #(embedder/usable-embedding %2 coll (es %1)) fit embs))
        ok-idx  (filterv #(r/ok? (emb-of %)) fit)
        records (mapv #(schema/entry->record-pure (es %) coll (:ok (emb-of %))) ok-idx)
        landed  (when (seq records)
                  (resilient-within config-atom budget/reconnect-wait-ms
                    (d/deref! :add (milvus/add coll records :upsert? true)
                              budget/write-call-timeout-ms)
                    ::landed))
        fail    (when-not (= ::landed landed) landed)]
    (into {}
          (map (fn [k]
                 (let [[i _] (ies k)
                       res   (emb-of k)]
                   [i (cond
                        (refused k)  (refused k)
                        (r/err? res) (embed-failure res (ids k))
                        fail         fail
                        :else        (ids k))])))
          (range (count es)))))

(defn add-entries!
  "IMemoryStoreBatchWrite: write ENTRIES grouped by routed collection. Per
   collection: one ensure-collection!, then per chunk of :batch-records
   (default 256) one batch embed and one milvus upsert, under the resilient
   circuit/retry wrapper. Returns one add-entry! result per entry in input
   order; a failing record or chunk never loses the others' results."
  [config-atom entries]
  (let [es    (vec entries)
        cap   (max 1 (or (:batch-records @config-atom) default-batch-records))
        by-ix (reduce
               (fn [acc [{:keys [collection-name dimension] :as routed} ies]]
                 (let [ensured (try (index/ensure-collection! collection-name dimension
                                                              (routing/space-for routed))
                                    nil
                                    (catch Exception e
                                      {:success? false :error :milvus/ensure-failed
                                       :errors [(or (ex-message e) (str (class e)))]}))]
                   (if ensured
                     (into acc (map (fn [[i _]] [i ensured])) ies)
                     (reduce (fn [a chunk]
                               (into a (try (write-chunk! config-atom collection-name (vec chunk))
                                            (catch Exception e
                                              (let [f {:success? false :error :milvus/batch-failed
                                                       :errors [(or (ex-message e) (str (class e)))]}]
                                                (into {} (map (fn [[i _]] [i f])) chunk))))))
                             acc
                             (partition-all cap ies)))))
               {}
               (group-by-collection es))]
    (mapv by-ix (range (count es)))))

(m/=> add-entries! [:=> [:cat :any [:sequential map?]] [:vector :any]])

(def ReadFailure
  "One collection that could not answer a read."
  [:map {:closed true}
   [:collection :string]
   [:message [:maybe :string]]])

(def WriteFailure
  "One collection that did not take a write (delete)."
  [:map {:closed true}
   [:collection :string]
   [:message [:maybe :string]]])

(defn- collection-failure
  "A ReadFailure / WriteFailure for `coll`, from the exception it raised."
  [coll ^Throwable e]
  {:collection coll :message (or (ex-message e) (str (class e)))})

(defn- fold-collections
  "Run STEP `(fn [coll] value-or-nil)` over `colls` in order, stopping at the
   first non-nil value when `stop-on-hit?`. A collection that does not exist
   (`lookup/missing-collection?`) answered: it holds nothing. Any other
   exception is a failure. Returns `{:found v :failed [..] :cause e}`."
  [step colls stop-on-hit?]
  (reduce (fn [acc coll]
            (try
              (let [v (step coll)]
                (if (and stop-on-hit? (some? v))
                  (reduced (assoc acc :found v))
                  acc))
              (catch Exception e
                (if (lookup/missing-collection? e)
                  acc
                  (-> acc
                      (update :failed conj (collection-failure coll e))
                      (update :cause #(or % e)))))))
          {:failed []}
          colls))

(defn locate-entry
  "Ask each of `colls`, in order, for `id` through FETCH
   (`(fn [coll id] value-or-nil)`), stopping at the first value.

     r/ok value   some collection answered with it
     r/ok nil     EVERY collection answered and none holds `id` - absence.
                  A configured collection that was never created counts as
                  answered (`lookup/missing-collection?`): it holds nothing.
     r/err :milvus/read-incomplete {:id :failed [ReadFailure ...] :cause e}
                  no value was found AND at least one collection failed, so
                  absence cannot be told from an outage

   A hit wins over a failing neighbour. Never throws: the decision is data,
   and `located-value` is the boundary that raises it."
  [fetch colls id]
  (let [{:keys [found failed cause]} (fold-collections #(fetch % id) colls true)]
    (cond
      (some? found) (r/ok found)
      (seq failed)  (r/err :milvus/read-incomplete
                           {:id id :failed failed :cause cause})
      :else         (r/ok nil))))

(m/=> locate-entry [:=> [:cat fn? [:sequential :string] :any] :map])

(defn located-value
  "The value a `locate-entry` result answers to a caller: the entry, nil for
   a true absence, or a raised ex-info for an incomplete read - never nil for
   a failure. ex-data carries `:hive-milvus/failed-collections`, the key
   `query-entries` uses.

   The ex-info wraps the first failing collection's exception as its cause,
   so `resilient` classifies it by that cause: a TRANSIENT cause is retried
   once and, if still failing, answered as the legacy
   `{:success? false ...}` map; a FATAL cause is re-thrown by `resilient`
   (`retry/classify-err`), so the caller sees this ex-info."
  [res]
  (if (r/ok? res)
    (:ok res)
    (throw (ex-info (str "milvus read of " (pr-str (:id res)) " incomplete: "
                         (count (:failed res)) " collection(s) unreachable,"
                         " absence cannot be told from an outage")
                    {:hive-milvus/failed-collections (:failed res)
                     :id (:id res)}
                    (:cause res)))))

(defn get-entry
  "The entry `id`, or nil when every known collection answered and none
   holds it (a configured collection that was never created answers 'none').

   A collection that cannot be read is NOT absence: when no collection holds
   `id` and one failed, the read raises inside `resilient` (see
   `located-value`). A transient cause is retried once, then answered as
   `{:success? false :errors [..] :reconnecting? true}`; a fatal cause
   propagates as the ex-info. Either way, never nil."
  [config-atom id]
  (resilient config-atom
    (located-value
     (locate-entry query/get-entry-by-id
                   (lookup/known-collections config-atom)
                   id))))

(defn- merge-keep-embedding!
  "FETCH port for `locate-entry`: read `id` from `coll` with its vector, merge
   `updates`, upsert in place. The merged entry, or nil when `coll` lacks `id`."
  [updates coll id]
  (let [rows (d/deref! :query-scalar (milvus/query-scalar coll
                {:filter            (str "id == \"" id "\"")
                 :limit             1
                 :output-fields     ["id" "embedding" "type" "tags" "content"
                                     "content_hash" "created" "updated"
                                     "duration" "expires"
                                     "access_count" "helpful_count" "unhelpful_count"
                                     "project_id"]
                 :consistency-level :strong}))]
    (when-let [row (first rows)]
      (let [existing  (schema/record->entry row)
            embedding (:embedding row)
            merged    (-> existing
                          (merge updates)
                          (assoc :id id :updated (schema/now-iso)))
            record    (schema/entry->record-pure merged coll embedding)]
        (d/deref! :add (milvus/add coll [record] :upsert? true))
        merged))))

(defn update-fields-keep-embedding!
  "Update entry fields without re-embedding.

   Reads the existing record (including its :embedding vector via
   query-scalar), merges `updates`, and upserts in place via
   `entry->record-pure` with the retrieved vector. Suitable for
   metadata-only changes (e.g. :kg-incoming back-edge bookkeeping)
   where re-running the embedder on unchanged content is wasted work
   — and on 4096d Venice that waste blows past the 30 s memory-write
   timeout when an add fans out updates to multiple KG targets.

   Returns the merged entry on success, nil when every known collection
   answered and none holds `id`. A collection that failed is not absence
   (see `locate-entry` / `located-value`): a transient cause reaches the
   caller as the legacy failure map from `resilient`, a fatal cause as the
   raised ex-info. Never a nil that reads as 'unknown id'."
  [config-atom id updates]
  (resilient config-atom
    (located-value
     (locate-entry (partial merge-keep-embedding! updates)
                   (lookup/known-collections config-atom)
                   id))))

(defn update-failure
  "The legacy error map `update-entry!` answers for a relocate-pipeline
   r/err `res` on `id`:

     {:error category :id id :detail (dissoc res :error) :reconnecting? bool}

   `:reconnecting?` says whether a retry can change the answer, the same
   flag `resilient`'s failure map carries, so a queue drain re-queues only
   transient failures. Only a `:boundary/*` effect error (a Milvus call that
   threw) or a `:milvus/read-incomplete` locate (some collection could not
   be read, see `lookup/locate-collection`) can be transient, and only when
   a message it carries is a transport drop or timeout (`failure/classify`).
   Routing, embedding and collector errors are permanent. Pure."
  [id res]
  (let [category       (:error res)
        transient-msg? (fn [msg]
                         (boolean
                          (and (string? msg)
                               (or (re-find #"(?i)timed out" msg)
                                   (failure/transient?
                                    (failure/classify (ex-info msg {})))))))
        messages       (cond
                         (= :milvus/read-incomplete category)
                         (map :message (:failed res))

                         (and (keyword? category)
                              (= "boundary" (namespace category)))
                         [(:message res)]

                         :else nil)]
    {:error         category
     :id            id
     :detail        (dissoc res :error)
     :reconnecting? (boolean (some transient-msg? messages))}))

(defn update-result
  "The hive-spi write-contract value (`hive-spi.memory.contract/UpdateResult`)
   for a `relocate-update` result `res` on `id`. Pure:

     r/ok merged             -> the merged entry, carrying `id` as its :id
                                (an :id inside the updates cannot rename it)
     r/err :collector/not-found -> nil, the id is absent
     any other r/err         -> the `update-failure` map (:error non-nil)"
  [id res]
  (cond
    (r/ok? res)                            (assoc (:ok res) :id id)
    (= :collector/not-found (:error res))  nil
    :else                                  (update-failure id res)))

(defn update-entry!
  "Update an entry's fields. Routing-aware via the CPPB-layered
   pipeline — when the merged entry's target collection differs from
   its current collection, the pipeline relocates it transparently.

   Delegates to `hive-milvus.relocate.pipeline/relocate-update` and answers
   its result through `update-result`: the merged entry (carrying `id`) on
   success, nil when `id` is unknown, or the `update-failure` map
   (`{:error .. :reconnecting? transient?}`) for downstream errors - each a
   value of hive-spi's UpdateResult contract.

   Migration path: callers that want railway-tracked errors should
   call `reloc-pipeline/relocate-update` directly instead of this
   facade."
  [config-atom id updates]
  (update-result id (reloc-pipeline/relocate-update config-atom id updates)))

(defn delete-everywhere
  "Delete `id` from every one of `colls` through DELETE (`(fn [coll id])`).

     r/ok true    every collection took the delete (an unknown id included;
                  a collection that was never created holds nothing to
                  delete, see `lookup/missing-collection?`)
     r/err :milvus/write-incomplete {:id :failed [WriteFailure ...] :cause e}
                  some collection did not, so the entry may survive there

   Every collection is attempted even after a failure. Never throws."
  [delete colls id]
  (let [{:keys [failed cause]} (fold-collections #(delete % id) colls false)]
    (if (seq failed)
      (r/err :milvus/write-incomplete {:id id :failed failed :cause cause})
      (r/ok true))))

(m/=> delete-everywhere [:=> [:cat fn? [:sequential :string] :any] :map])

(defn deleted-value
  "The value a `delete-everywhere` result answers: true, or a raised ex-info
   when some collection did not take the delete. Like `located-value`, the
   ex-info wraps the first failing collection's exception as its cause (so
   `resilient` classifies it) and carries `:hive-milvus/failed-collections`."
  [res]
  (if (r/ok? res)
    (:ok res)
    (throw (ex-info (str "milvus delete of " (pr-str (:id res)) " incomplete: "
                         (count (:failed res)) " collection(s) did not take it,"
                         " the entry may survive there")
                    {:hive-milvus/failed-collections (:failed res)
                     :id (:id res)}
                    (:cause res)))))

(defn delete-entry!
  "Delete `id` from every known collection. true when every collection took
   the delete (one that was never created has nothing to take). A collection
   that failed means the delete did not land, so it raises inside
   `resilient` (`deleted-value`): a transient cause is retried once and then
   answered as the hive-spi Failure map (`{:success? false ...}`), a fatal
   cause propagates as the ex-info. Never a `true` for a lost delete."
  [config-atom id]
  (resilient config-atom
    (deleted-value
     (delete-everywhere (fn [coll id] (d/deref! :delete (milvus/delete coll [id])))
                        (lookup/known-collections config-atom)
                        id))))

(defn target-collection-for
  "Resolve the canonical Milvus collection for `entry` per current
   routing config (per-type → per-dim). Returns the collection name
   string. Implements `IMemoryStoreWithRouting/target-collection-for`."
  [_config-atom entry]
  (-> entry routing/coll-for-entry :collection-name))

(defn relocate-entry!
  "Move entry `id` from its current collection to the canonical target.
   Implements `IMemoryStoreWithRouting/relocate-entry!`, and with `opts`
   `IMemoryStoreRoutingEmbedText/relocate-entry-with!`: `(:embed-text opts)`
   is embedded in place of the stored content, and never stored.

   Delegates to `hive-milvus.relocate.pipeline/relocate-one`, which is
   the CPPB-layered (Collect -> Promote -> Boundary) implementation.
   This wrapper unwraps the pipeline's r/ok / r/err result back into
   the legacy raw-map shape callers expect:

     {:moved? true  :from src :to target :id id}                on move
     {:moved? false :from src :to target :id id}                on no-op
     {:moved? false :from nil :to nil :id id :reason :not-found}
        when the id resolves to no collection
     {:moved? false :error <category> :id id :detail err-data}
        when the pipeline returns r/err for any other reason

   Migration path: callers that want railway-tracked errors should
   call `reloc-pipeline/relocate-one` directly instead of this
   facade; they get an r/ok / r/err with full error context."
  ([config-atom id] (relocate-entry! config-atom id nil))
  ([config-atom id opts]
   (let [res (reloc-pipeline/relocate-one config-atom id (select-keys opts [:embed-text]))]
     (cond
       (r/ok? res)
       (:ok res)

       (= :collector/not-found (:error res))
       {:moved? false :from nil :to nil :id id :reason :not-found}

       :else
       {:moved? false :error (:error res) :id id
        :detail (dissoc res :error)}))))

(def FanOutOutcome
  "What one collection contributed to a fan-out: its rows, and — when it could
   not be reached — the message saying so. Rows and an error are not exclusive;
   a partial read may carry both."
  [:map {:closed true}
   [:collection :string]
   [:rows [:sequential :any]]
   [:error {:optional true} [:maybe :string]]])

(def FanOut
  "The rows a fan-out gathered, and the collections whose silence is unexplained
   by the data. `:failed` empty means every collection answered."
  [:map {:closed true}
   [:rows [:sequential :any]]
   [:failed [:sequential [:map {:closed true}
                          [:collection :string]
                          [:message [:maybe :string]]]]]])

(defn fan-out
  "Fold per-collection OUTCOMES into gathered rows and the failures that make an
   empty result unreliable.

   Pure, and the whole of the isolation policy: a failing collection contributes
   whatever rows it managed and is recorded in `:failed`, rather than sinking
   the query or vanishing."
  [outcomes]
  {:rows   (into [] (mapcat :rows) outcomes)
   :failed (into [] (keep (fn [{:keys [collection error]}]
                            (when error {:collection collection :message error})))
                 outcomes)})

(defn read-outcome
  "Successful reads retain their vector API. An incomplete read is an error
   Result with partial rows as diagnostic data, never a match vector."
  [rows failed]
  (if (seq failed)
    (r/err :milvus/read-incomplete
           {:failed (vec failed) :partial (vec rows)})
    (vec rows)))

(m/=> fan-out [:=> [:cat [:sequential FanOutOutcome]] FanOut])

(defn collection-outcome
  "One collection's FanOutOutcome for a scalar query: up to `limit` rows matching
   `filter-expr`, read through FETCH (`(fn [filter-expr page-limit] rows)`).

   A `limit` above Milvus's per-query cap is served in pages that each stay
   within it (`enumerate/rows-matching`), so a large limit returns rows, never
   a failure dressed as an empty result. A collection that cannot be read
   yields `:rows []` with its `:error`."
  [fetch coll-name filter-expr limit]
  (try
    {:collection coll-name
     :rows (enumerate/rows-matching fetch filter-expr limit)}
    (catch Exception e
      (log/warn "milvus query-entries: collection"
                coll-name "failed:" (ex-message e)
                "(returning [] for this coll)")
      {:collection coll-name :rows [] :error (or (ex-message e) (str (class e)))})))

(defn scan-deadline-ms
  "Deref bound for a scalar read of `rows` rows projecting `fields`: the base
   deadline plus an allowance per row, dearer when `content` is among them."
  [rows fields]
  (budget/read-deadline-ms (d/timeout-ms) rows
                           (if (some #{"content"} fields)
                             budget/scalar-row-cost-ms
                             budget/projected-row-cost-ms)))

(defn query-entries
  "Scalar fan-out. The deadline of each page scales with the rows it asks for.
   A collection that cannot answer (timeout included) makes the whole result an
   error Result (`read-outcome`), never a match vector."
  [config-atom opts]
  (resilient config-atom
    (let [colls (lookup/known-collections config-atom)
          {:keys [limit output-fields order-by] :or {limit 100}} opts
          fields (or output-fields schema/default-read-fields)
          filter-expr (or (schema/build-filter-expr opts) "id != \"\"")
          outcomes (mapv
                    (fn [coll-name]
                      (let [indexed (delay (index/ensure-scalar-indexes! coll-name))]
                        (collection-outcome
                         (fn [filt page-limit]
                           @indexed
                           (d/deref! :query-scalar (milvus/query-scalar coll-name
                              {:filter filt :limit page-limit
                               :output-fields fields :consistency-level :bounded})
                                     (scan-deadline-ms page-limit fields)))
                         coll-name filter-expr limit)))
                    colls)
          {:keys [rows failed]} (fan-out outcomes)]
      (read-outcome (vec (take limit (apply-order-by (mapv schema/record->entry rows) order-by))) failed))))

(defn- id-literal
  "`s` as a Milvus string literal."
  [s]
  (str "\"" (-> (str s) (str/replace "\\" "\\\\") (str/replace "\"" "\\\"")) "\""))

(defn- field->key
  "The entry key a Milvus column name or entry-key name denotes."
  [f]
  (keyword (str/replace (name (keyword f)) "_" "-")))

(defn- project-entry
  "`entry` narrowed to `output-fields` (columns or entry keys); :id survives."
  [entry output-fields]
  (if (seq output-fields)
    (select-keys entry (conj (mapv field->key output-fields) :id))
    entry))

(defn page-step
  "One step of a page walk over `colls`, through FETCH
   (`(fn [coll filter-expr limit] rows)`), for a cursor
   `{:coll i :after id-or-nil}` (nil starts at the first collection).

   Rows are walked per collection in ascending id order, keyset-style
   (`id > after`), so a page never holds more than `limit` rows and no offset
   window caps the walk. The cursor moves past the last id the page READ, not
   the last it kept: `:keep?` may drop rows (an exact prefix test) while the
   walk still advances. A page shorter than `limit` closes its collection and
   moves to the next. Returns `{:rows [raw-row ..] :next-cursor cursor-or-nil}`,
   `:next-cursor` nil exactly when the last collection is exhausted.

   Raises when a fetched page is not in ascending id order - the keyset walk
   would silently skip rows - and when the cursor is malformed."
  [fetch colls base limit keep? cursor]
  (let [{:keys [coll after] :or {coll 0}} cursor
        limit (max 1 limit)]
    (when (and cursor (not (map? cursor)))
      (throw (ex-info "malformed page cursor" {:cursor cursor})))
    (if (>= coll (count colls))
      {:rows [] :next-cursor nil}
      (let [filt (cond->> (or base "id != \"\"")
                   after (#(str "(" % ") and id > " (id-literal after))))
            rows (vec (fetch (nth colls coll) filt limit))
            ids  (mapv :id rows)]
        (when-not (= ids (sort ids))
          (throw (ex-info "Milvus returned a page out of id order; keyset paging cannot continue"
                          {:error :page/unordered :collection (nth colls coll)})))
        (let [full? (>= (count rows) limit)
              more? (or full? (< (inc coll) (count colls)))]
          {:rows        (filterv keep? rows)
           :next-cursor (when more?
                          (if full?
                            {:coll coll :after (:id (peek rows))}
                            {:coll (inc coll) :after nil}))})))))

(defn- raise-failure
  "A `resilient` failure map is not a page or a count: raise it."
  [what res]
  (if (and (map? res) (false? (:success? res)))
    (throw (ex-info (str "milvus " what " failed: " (first (:errors res)))
                    {:error :milvus/read-failed :detail res}))
    res))

(defn query-page
  "IMemoryStorePage: one page of the entries matching `opts` (the query-entries
   filter keys plus :content-hash-prefix), `{:rows :next-cursor}`. :limit is the
   page size (default 100, at most `enumerate/max-page`), :output-fields the
   projection, :cursor nil to start or the previous :next-cursor. Never an empty
   page for a failure: a collection that cannot answer raises."
  [config-atom {:keys [limit output-fields cursor content-hash-prefix] :or {limit 100} :as opts}]
  (raise-failure
   "query-page"
   (resilient config-atom
     (let [colls  (lookup/known-collections config-atom)
           limit  (min enumerate/max-page (max 1 limit))
           fields (vec (distinct (concat (or output-fields schema/default-read-fields)
                                         ["id"]
                                         (when-not (str/blank? content-hash-prefix)
                                           ["content_hash"]))))
           base   (schema/build-filter-expr opts)
           fetch  (fn [coll filt page-limit]
                    (try
                      (d/deref! :query-scalar
                                (milvus/query-scalar coll
                                  {:filter filt :limit page-limit :output-fields fields
                                   :consistency-level :bounded})
                                (scan-deadline-ms page-limit fields))
                      (catch Exception e
                        (if (lookup/missing-collection? e) [] (throw e)))))
           {:keys [rows next-cursor]}
           (page-step fetch colls base limit
                      #(schema/hash-prefix-match? content-hash-prefix %) cursor)]
       {:rows        (mapv #(project-entry (schema/record->entry %) output-fields) rows)
        :next-cursor next-cursor}))))

(defn count-entries
  "IMemoryStoreCount: the exact number of entries matching `opts` (the
   query-entries filter keys; :limit :order-by :output-fields are ignored),
   summed over the known collections with a server-side count(*). Raises when
   a collection cannot answer; a failure is never 0."
  [config-atom {:keys [content-hash-prefix] :as opts}]
  (when (and (not (str/blank? content-hash-prefix))
             (not= content-hash-prefix (schema/hash-prefix-literal content-hash-prefix)))
    (throw (ex-info "count-entries: :content-hash-prefix holds LIKE wildcards or quotes; count by walking query-page"
                    {:error :count/inexact-prefix :prefix content-hash-prefix})))
  (raise-failure
   "count-entries"
   (resilient config-atom
     (let [filt (or (schema/build-filter-expr opts) "id != \"\"")]
       (reduce
        (fn [total coll]
          (+ total
             (try
               (let [row (first (d/deref! :query-scalar
                                          (milvus/query-scalar coll
                                            {:filter filt :output-fields ["count(*)"] :limit 1})))
                     n   (get row (keyword "count(*)"))]
                 (if (nat-int? n)
                   n
                   (throw (ex-info "Milvus count aggregation returned no count"
                                   {:type :milvus/count-unavailable :collection coll :row row}))))
               (catch Exception e
                 (if (lookup/missing-collection? e) 0 (throw e))))))
        0
        (lookup/known-collections config-atom))))))

(defn search-context
  "The live collaborators a semantic search runs against. `:query-template` of
   OPTS is the caller's query template; without one the query is embedded as
   given."
  ([config-atom] (search-context config-atom nil))
  ([config-atom {:keys [query-template]}]
   (search-pipeline/context
     {:resolver (search-target/default-resolver config-atom)
      :embedder (search-boundary/collection-embedder query-template)
      :searcher (search-boundary/milvus-vector-search)})))

(defn search-with
  "Search entries, best first. Any failed target returns an error Result
   with diagnostic partial rows, never absence disguised as metadata."
  [ctx query-text opts]
  (let [{:keys [results failed]} (search-pipeline/search ctx (assoc opts :text query-text))]
    (read-outcome results
                  (mapv (fn [{:keys [collection error] :as f}]
                          {:collection collection :message (str (or (:message f) error))})
                        failed))))

(defn search-similar
  "Semantic search. Returns entries, best first. A target that failed (a
   timeout included) makes the result an error Result (see `search-with`),
   never an empty match vector. `:output-fields` narrows the columns read;
   `:query-template` names the template the query is shaped with before it is
   embedded (absent: embedded as given)."
  [config-atom query-text opts]
  (resilient config-atom
    (search-with (search-context config-atom opts) query-text opts)))

(defn supports-semantic-search? [config-atom] (boolean (some port/provider-available-for? (lookup/known-collections config-atom))))

(defn cleanup-expired!
  [config-atom]
  (resilient config-atom
    (let [now       (schema/now-iso)
          protected (ports/protected-ids)]
      (reduce
       (fn [total coll-name]
         (try
           (let [expired (d/deref! :query-scalar (milvus/query-scalar coll-name
                            {:filter (str "expires != \"\" and expires < \"" now "\"")
                             :output-fields ["id"]
                             :limit 10000}))
                 ids     (into [] (comp (map :id) (remove protected)) expired)
                 spared  (- (count expired) (count ids))]
             (when (seq ids)
               (d/deref! :delete (milvus/delete coll-name ids))
               (log/info "Cleaned up" (count ids) "expired entries from Milvus collection" coll-name
                         (when (pos? spared)
                           (str "(" spared " spared by synthesis afterlife)"))))
             (+ total (count ids)))
           (catch Exception _ total)))
       0
       (lookup/known-collections config-atom)))))

(defn entries-expiring-soon
  [config-atom days opts]
  (resilient config-atom
    (let [now        (java.time.ZonedDateTime/now (java.time.ZoneId/systemDefault))
          horizon    (str (.plusDays now days))
          now-str    (str now)
          filter-cls (cond-> [(str "expires != \"\" and expires > \"" now-str
                               "\" and expires < \"" horizon "\"")]
                       (:project-id opts)
                       (conj (str "project_id == \"" (:project-id opts) "\"")))]
      (mapcat
       (fn [coll-name]
         (try
           (mapv schema/record->entry
                 (d/deref! :query-scalar (milvus/query-scalar coll-name
                    {:filter (str/join " and " filter-cls)
                     :output-fields schema/default-read-fields
                     :limit 1000})))
           (catch Exception _ [])))
       (lookup/known-collections config-atom)))))

(defn find-duplicate
  [config-atom type content-hash opts]
  (resilient config-atom
    (let [colls       (if type
                        [(:collection-name (routing/coll-for-type type))]
                        (lookup/known-collections config-atom))
          filter-cls  (cond-> [(str "type == \"" (name type) "\"")
                               (str "content_hash == \"" content-hash "\"")]
                        (:project-id opts)
                        (conj (str "project_id == \"" (:project-id opts) "\"")))
          filter-expr (str/join " and " filter-cls)]
      (some (fn [coll-name]
              (try
                (when-let [hit (first (d/deref! :query-scalar (milvus/query-scalar coll-name
                                         {:filter filter-expr
                                          :output-fields schema/default-read-fields
                                          :limit 1})))]
                  (schema/record->entry hit))
                (catch Exception _ nil)))
            colls))))

(def CollectionCount
  [:map
   [:collection :string]
   [:count [:int {:min 0}]]])

(def CollectionCountFailure
  [:map
   [:collection :string]
   [:error :string]])

(def StoreStatus
  [:map
   [:backend [:= "milvus"]]
   [:configured? :boolean]
   [:entry-count [:maybe [:int {:min 0}]]]
   [:collections [:map-of :string [:int {:min 0}]]]
   [:errors [:vector CollectionCountFailure]]
   [:supports-search? :boolean]
   [:capabilities [:vector :keyword]]])

(defn- collection-count
  [collection-name]
  (let [row (first (d/deref! :query-scalar (milvus/query-scalar
                     collection-name
                     {:filter "id != \"\""
                      :output-fields ["count(*)"]
                      :limit 1})))
        n (get row (keyword "count(*)"))]
    (if (nat-int? n)
      n
      (throw (ex-info "Milvus count aggregation returned no count"
                      {:type :milvus/count-unavailable
                       :collection collection-name
                       :row row})))))

(m/=> collection-count [:=> [:cat :string] [:int {:min 0}]])

(defn- collect-count
  [collection-name]
  (try
    {:collection collection-name
     :count (collection-count collection-name)}
    (catch Exception e
      {:collection collection-name
       :error (or (ex-message e) (str (class e)))})))

(def capabilities
  "What callers may rely on beyond the port. :embed-text: an entry's transient
   :embed-text is embedded in place of its :content and never stored."
  [:embed-text])

(defn store-status
  [config-atom]
  (resilient config-atom
    (let [outcomes (mapv collect-count (lookup/known-collections config-atom))
          errors (into [] (keep #(when (:error %) (select-keys % [:collection :error]))) outcomes)
          coll-counts (into {} (keep #(when-let [n (:count %)] [(:collection %) n])) outcomes)]
      {:backend "milvus"
       :configured? (boolean (milvus/connected?))
       :entry-count (when (empty? errors) (reduce + 0 (vals coll-counts)))
       :collections coll-counts
       :errors errors
       :supports-search? (and (boolean (milvus/connected?))
                              (supports-semantic-search? config-atom))
       :capabilities capabilities})))

(m/=> store-status [:=> [:cat :any] StoreStatus])

(defn reset-store!
  [config-atom]
  (resilient config-atom
    (doseq [coll-name (lookup/known-collections config-atom)]
      (try
        (when (d/deref! :has-collection (milvus/has-collection coll-name))
          (d/deref! :drop-collection (milvus/drop-collection coll-name))
          (index/invalidate-loaded-collection! coll-name))
        (catch Exception _ nil)))
    true))