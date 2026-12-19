(in-package #:cl-libp2p)

(defmacro with-open-stream ((var node address protocol &rest options) &body body)
  `(cl:with-open-stream (,var (open-stream ,node ,address ,protocol ,@options))
     ,@body))

(defmacro with-accepted-stream ((var node protocol &rest options) &body body)
  `(cl:with-open-stream (,var (accept-stream ,node ,protocol ,@options))
     ,@body))

(defmethod stream-element-type ((stream peer-stream)) '(unsigned-byte 8))

(defmethod open-stream-p ((stream peer-stream))
  (let ((node (stream-node stream)))
    (bt2:with-lock-held ((node-lock node))
      (and (not (failure node)) (call-next-method)))))

(defmethod close ((stream peer-stream) &key abort)
  (declare (ignore abort))
  (let ((status (ffi:release (handle stream))))
    (call-next-method)
    (unless (eq status :stale-handle) (checked status :close-stream) t)))

(defun octets (length)
  (make-array length :element-type '(unsigned-byte 8)))

(defmethod gray:stream-read-byte ((stream peer-stream))
  (let ((byte (octets 1)))
    (if (zerop (read-octets stream byte)) :eof (aref byte 0))))

(defmethod gray:stream-write-byte ((stream peer-stream) byte)
  (check-type byte (unsigned-byte 8))
  (let ((buffer (octets 1)))
    (setf (aref buffer 0) byte)
    (when (zerop (write-octets stream buffer)) (checked :io :write))
    byte))

;; For simple octet vectors pass each span directly to CFFI. Stage other
;; sequences through one bounded scratch buffer, including displaced arrays.
(defun transfer-sequence (stream sequence start end direction)
  (let* ((limit (or end (length sequence)))
         (direct (typep sequence '(simple-array (unsigned-byte 8) (*))))
         (buffer (if direct sequence (octets (min 65536 (- limit start))))))
    (loop with pos = start
          while (< pos limit)
          for offset = (if direct pos 0)
          for size = (min 65536 (- limit pos))
          for stop = (+ offset size)
          do (ecase direction
               (:read
                (let ((n (read-octets stream buffer :start offset :end stop)))
                  (when (zerop n) (return pos))
                  (unless direct (replace sequence buffer :start1 pos :end2 n))
                  (incf pos n)))
               (:write
                (unless direct (replace buffer sequence :start2 pos :end2 (+ pos size)))
                (loop while (< offset stop)
                      for n = (write-octets stream buffer :start offset :end stop)
                      do (when (zerop n) (checked :io :write))
                         (incf offset n))
                (incf pos size)))
          finally (return pos))))

(defmethod gray:stream-read-sequence ((stream peer-stream) sequence start end &key &allow-other-keys)
  (transfer-sequence stream sequence start end :read))

(defmethod gray:stream-write-sequence ((stream peer-stream) sequence start end &key &allow-other-keys)
  (transfer-sequence stream sequence start end :write)
  sequence)

;; Writes go straight to the transport. There is no Lisp output buffer.
(defmethod gray:stream-finish-output ((stream peer-stream)) nil)
(defmethod gray:stream-force-output ((stream peer-stream)) nil)
(defmethod gray:stream-clear-output ((stream peer-stream)) nil)
