;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: MIT

(ns hive-milvus.embed.adapter
  "Binds `hive-milvus.embed.port/IEmbedder` to the host's embedding service,
   resilient failover chain and Chroma embed call. The host installs it at
   addon-init via `install!`; until then the core runs on the port's
   NoopEmbedder.

   Every host call is soft-resolved through the var at call time
   (hive-addon.host), so this namespace loads with no host on the classpath.
   Each one declares its own degraded value, matching the type its call site
   expects: a provider lookup gives nil, a predicate gives false, a collection
   listing gives nil, and an embed call gives an :embedder/host-absent Result.
   A blanket (r/err ..) would be WRONG here, because a map is truthy and would
   be threaded on as if it were a provider or a chain."
  (:require [hive-addon.host :as host]
            [hive-dsl.result :as r]
            [hive-milvus.embed.port :as port]
            [taoensso.timbre :as log]))

;; =============================================================================
;; Host services
;; =============================================================================

(host/defsoft resolve-provider-for-type
  'hive-mcp.embeddings.service/resolve-provider-for-type :absent (constantly nil))

(host/defsoft resolve-provider-for-type+size
  'hive-mcp.embeddings.service/resolve-provider-for-type+size :absent (constantly nil))

(host/defsoft resolve-provider-chain-for-type+size
  'hive-mcp.embeddings.service/resolve-provider-chain-for-type+size :absent (constantly nil))

(host/defsoft get-provider-for
  'hive-mcp.embeddings.service/get-provider-for :absent (constantly nil))

(host/defsoft embed-for-collection
  'hive-mcp.embeddings.service/embed-for-collection
  :absent (fn [collection-name _text]
            (r/err :embedder/host-absent {:collection-name collection-name})))

(host/defsoft no-embed-type?
  'hive-mcp.embeddings.service/no-embed-type? :absent (constantly false))

(host/defsoft type->collection-names
  'hive-mcp.embeddings.service/type->collection-names :absent (constantly nil))

(host/defsoft get-dimension-for
  'hive-mcp.embeddings.service/get-dimension-for :absent (constantly nil))

(host/defsoft list-configured-collections
  'hive-mcp.embeddings.service/list-configured-collections :absent (constantly nil))

(host/defsoft provider-available-for?
  'hive-mcp.embeddings.service/provider-available-for? :absent (constantly false))

(host/defsoft collection-backed?
  'hive-mcp.embeddings.service/collection-backed? :absent (constantly false))

(host/defsoft resilient-embedder
  'hive-mcp.embeddings.resilient/resilient-embedder :absent (constantly nil))

(host/defsoft embed-text-active
  ;; hive-mcp feb2d8cd (2026-09-16) moved hive-mcp.chroma.embeddings to
  ;; hive-mcp.embeddings.active. Same two-arity contract:
  ;; (embed-text provider text).
  'hive-mcp.embeddings.active/embed-text
  :absent (fn [_embedder _content] ::absent))

(defn- embed-text
  "Embed CONTENT with EMBEDDER through hive-mcp.embeddings.active. Its
   absence is the one host-absent throw, so a missing seam fails the first
   write loudly instead of resolving to nil. Measured 2026-09-17: the live
   coordinator ran a host past the feb2d8cd move while this adapter still
   named the old chroma home, and every memory add failed. The test host is
   now pinned past that move, so the legacy home is no longer consulted."
  [embedder content]
  (let [v (embed-text-active embedder content)]
    (if (not= ::absent v)
      v
      (throw (ex-info "embed-text unavailable: host absent"
                      {:error :embedder/host-absent
                       :tried '[hive-mcp.embeddings.active/embed-text]})))))

;; =============================================================================
;; Adapter
;; =============================================================================

(defn- routing-map [provider]
  (when provider
    (select-keys provider [:collection-name :dimension :max-tokens :provider-key])))

(defn- resolve-provider [entry collection-name]
  (or (some-> (:type entry)
              resolve-provider-for-type
              :provider)
      (when collection-name
        (try (get-provider-for collection-name)
             (catch Exception _ nil)))))

(defn- resilient-embedder-for [entry collection-name content]
  (let [chain (some-> (:type entry)
                      (resolve-provider-chain-for-type+size content))]
    (if (seq chain)
      (resilient-embedder chain)
      (when-let [p (resolve-provider entry collection-name)]
        (resilient-embedder [{:provider p :provider-key :collection-fallback}])))))

(defrecord HiveMcpEmbedder []
  port/IEmbedder
  (-embed-entry [_ entry collection-name content]
    (if-let [embedder (resilient-embedder-for entry collection-name content)]
      (r/try-effect* :embedder/embed-failed
        (embed-text embedder content))
      (r/err :embedder/no-provider
             {:type            (:type entry)
              :collection-name collection-name})))
  (-embed-text [_ collection-name text]
    (embed-for-collection collection-name text))
  (-routing-for-type [_ memory-type]
    (routing-map (resolve-provider-for-type memory-type)))
  (-routing-for-type+size [_ memory-type content]
    (routing-map (resolve-provider-for-type+size memory-type content)))
  (-no-embed-type? [_ memory-type]
    (no-embed-type? memory-type))
  (-collection-names [_]
    (type->collection-names nil))
  (-dimension-for-collection [_ collection-name]
    (get-dimension-for collection-name))
  (-configured-collection-names [_]
    (keys (list-configured-collections)))
  (-provider-available-for? [_ collection-name]
    (provider-available-for? collection-name))
  (-collection-backed? [_ collection-name]
    (collection-backed? collection-name)))

(defonce ^:private unshaped-warned
  ;; [collection template] pairs already reported as embedded unshaped.
  (atom #{}))

(defn- embed-unshaped
  "Embed TEXT as given because the host has no query templates; one warning
   per process, collection and template."
  [collection-name template text]
  (let [k          [collection-name template]
        [before _] (swap-vals! unshaped-warned conj k)]
    (when-not (contains? before k)
      (log/warn "query template" template "NOT applied, query sent as given: collection"
                collection-name "- this host has no hive-mcp.embeddings.query"))
    (embed-for-collection collection-name text)))

(host/defsoft embed-query-for-collection
  'hive-mcp.embeddings.query/embed-query-for-collection
  :absent embed-unshaped)

(extend-type HiveMcpEmbedder
  port/IEmbedderQuery
  (-embed-query [_ collection-name template text]
    (embed-query-for-collection collection-name template text)))

(host/defsoft embed-batch-active
  'hive-mcp.embeddings.active/embed-batch
  :absent (fn [_embedder _texts] ::absent))

(extend-type HiveMcpEmbedder
  port/IEmbedderBatch
  (-embed-entries [this entries collection-name contents]
    (let [embedder (resilient-embedder-for (first entries) collection-name (first contents))
          batch    (when embedder
                     (r/rescue ::failed (embed-batch-active embedder (vec contents))))]
      (if (and (sequential? batch) (= (count batch) (count contents)))
        (mapv r/ok batch)
        (mapv #(port/-embed-entry this %1 collection-name %2) entries contents)))))

(host/defsoft space-for-resolved
  'hive-mcp.embeddings.service/space-for-resolved :absent (constantly nil))

(extend-type HiveMcpEmbedder
  port/IEmbedderSpace
  (-space-for-routing [_ routing]
    (space-for-resolved (select-keys routing [:provider-key :dimension]))))

(defn available?
  "True when the host's embedding service is on the classpath right now."
  []
  (host/available? 'hive-mcp.embeddings.service/resolve-provider-for-type))

(defn install!
  "Install the host-backed embedder into the port slot."
  []
  (port/set-embedder! (->HiveMcpEmbedder)))

(defn uninstall!
  []
  (port/reset-embedder!))
