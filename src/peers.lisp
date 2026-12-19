(in-package #:cl-libp2p)

(defun multiaddress (text)
  "Wrap an address for listening or dialing. Rust validates it on use."
  (check-type text string)
  (unless (and (<= 2 (length text) 512) (char= (char text 0) #\/))
    (checked :invalid :multiaddress))
  (%address (copy-seq text)))

(defun make-peer (source)
  "Describe a peer by node, address ending in /p2p/ID or bare peer ID."
  (let* ((text (if (typep source 'node) (node-address source) (address-string source)))
         (suffix (search "/p2p/" text :from-end t))
         (id (subseq text (if suffix (+ suffix 5) 0))))
    (unless (and (<= 1 (length id) 128) (not (find #\/ id)))
      (checked :invalid :make-peer))
    (%peer id (when (and suffix (plusp suffix)) (multiaddress text)))))

(defun peer-id (object)
  "Return the peer ID string of a node, peer, peer event or stream."
  (etypecase object
    (peer (copy-seq (%peer-id object)))
    (peer-event (peer object))
    (peer-stream (stream-peer object))
    ((or node multiaddress) (%peer-id (make-peer object)))))

(defun addresses (object)
  "Return known listening multiaddresses, including the peer ID."
  (let ((address (%peer-address (etypecase object
                                   (node (make-peer object))
                                   (peer object)))))
    (when address (list address))))

(defun connected-peers (node)
  "Snapshot authenticated peers independently of the notice queue."
  (check-type node node)
  (let ((text (checked (ffi:connected-peers (handle node)) :connected-peers)))
    (unless (zerop (length text))
      (mapcar #'make-peer (uiop:split-string text :separator '(#\Newline))))))
