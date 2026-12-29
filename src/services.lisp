(in-package #:cl-libp2p)

(defun service-peer-id (target)
  (peer-id (if (stringp target) (make-peer target) target)))

(defun service-text (bytes &optional (start 0) (end (length bytes)))
  (let ((text (make-string (- end start))))
    (loop for i from start below end
          do (setf (char text (- i start)) (code-char (aref bytes i))))
    text))

(defun service-lines (node op &optional (arg ""))
  (let ((bytes (service node op arg)))
    (unless (zerop (length bytes))
      (uiop:split-string (service-text bytes) :separator '(#\Newline)))))

(defun service-field (text)
  ;; Split only once. Values can contain '=' and must never be read or interned.
  (let ((i (position #\= text)))
    (cons (subseq text 0 i) (subseq text (1+ i)))))

(defstruct (identity-info (:conc-name identity-))
  (agent nil :type (or null string))
  (protocol nil :type (or null string))
  (observed nil :type (or null multiaddress))
  (listen nil :type list)
  (supports nil :type list))

(defun identify (node target)
  "Return the latest Identity info received from TARGET, or NIL if unavailable."
  (let ((fields (mapcar #'service-field
                        (service-lines node "identify" (service-peer-id target)))))
    (when fields
      (flet ((field (key) (cdr (assoc key fields :test #'string=)))
             (repeated (key)
               (loop for (name . value) in fields when (string= name key) collect value)))
        (make-identity-info :agent (field "agent") :protocol (field "protocol")
                            :observed (when (field "observed")
                                        (multiaddress (field "observed")))
                            :listen (mapcar #'multiaddress (repeated "listen"))
                            :supports (repeated "supports"))))))

(defun ping (node target)
  "Return the latest Ping round-trip time in microseconds, or NIL before a sample."
  (let ((bytes (service node "ping" (service-peer-id target))))
    (unless (zerop (length bytes)) (parse-integer (service-text bytes)))))

(defun disconnect (node target)
  "Request disconnection of TARGET."
  (service node "disconnect" (service-peer-id target))
  t)

(defun discovery-peers (node op)
  (loop for row in (service-lines node op)
        for tab = (position #\Tab row)
        for peer = (make-peer (subseq row (1+ tab)))
        unless (string= row (peer-id peer) :end1 tab) do (checked :invalid op)
        collect peer))

(defun mdns-peers (node)
  "Return the current mDNS discoveries, one peer per address."
  (discovery-peers node "mdns"))

(defun kad-peers (node)
  "Return the current Kademlia peers, one peer per address."
  (discovery-peers node "kad-peers"))

(defun kad-add (node address)
  "Supply a full peer address to Kademlia."
  (service node "kad-add" (address-string address))
  t)

(defun kad-bootstrap (node)
  "Start bootstrapping from known Kademlia peers."
  (service node "kad-bootstrap")
  t)

(defun kad-find (node target)
  "Start a closest-peers lookup for TARGET. Inspect KAD-PEERS for results."
  (service node "kad-find" (service-peer-id target))
  t)

(defun relay-reserve (node address)
  "Request a circuit reservation from a relay at a full peer address."
  (service node "relay-reserve" (address-string address))
  t)

(defun relay-addresses (node)
  "Return local circuit multiaddresses for active relay reservations."
  (mapcar #'multiaddress (service-lines node "relay-addresses")))

(defun autonat-status (node)
  "Return :UNKNOWN, :PRIVATE or :PUBLIC and the public multiaddress if known."
  (let ((text (service-text (service node "autonat"))))
    (cond ((string= text "unknown") (values :unknown nil))
          ((string= text "private") (values :private nil))
          ((uiop:string-prefix-p "public " text)
           (values :public (multiaddress (subseq text 7))))
          (t (checked :invalid :autonat)))))

(defun subscribe (node topic)
  "Subscribe to a GossipSub topic."
  (service node "subscribe" topic)
  t)

(defun unsubscribe (node topic)
  "Cancel a GossipSub subscription."
  (service node "unsubscribe" topic)
  t)

(defun publish (node topic data)
  "Publish DATA, a simple octet vector, to TOPIC."
  (check-type data (simple-array (unsigned-byte 8) (*)))
  (service node "publish" topic data)
  t)

(defun receive-message (node)
  "Return payload octets, topic and originating peer, or NIL if the queue is empty."
  (let ((bytes (service node "receive")))
    (unless (zerop (length bytes))
      ;; Only the first two LF bytes delimit headers. The body is opaque.
      (let* ((sender-end (position 10 bytes))
             (topic-start (1+ sender-end))
             (topic-end (position 10 bytes :start topic-start)))
        (values (subseq bytes (1+ topic-end))
                (service-text bytes topic-start topic-end)
                (make-peer (service-text bytes 0 sender-end)))))))

(defun node-stats (node)
  "Return an alist of counter names (strings) and integers."
  (loop for line in (service-lines node "stats")
        for (key . value) = (service-field line)
        collect (cons key (parse-integer value))))

(defun node-logs (node)
  "Return log records as a list of alists with string keys and values."
  (loop for line in (service-lines node "logs")
        collect (mapcar #'service-field (uiop:split-string line :separator '(#\Space)))))
