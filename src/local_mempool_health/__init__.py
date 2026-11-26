"""Local mempool relationship to blocks: the scientific core.

The modules form one pipeline, each with a narrow input:

``observations``  tracer JSON line -> typed ``Observation``
``evidence``      observations -> first-seen facts per transaction (``Evidence``)
``stock``         ordered mempool mutations -> reconstructed resident set (``StockState``)
``resources``     db-sync ``tx_cbor`` row -> exact resources (``TxResources``)
``chain``         db-sync block row -> ``Block`` with members and parameters
``timing``        block -> current EB outcome and packing envelope
``packing``       resource-only joint packing and the proportional count ceiling
``calculation``   one block plus evidence and stock -> ``BlockResult``
``compact``       results -> the renderer's integer-only ``CompactFigure``
``figure``        ``CompactFigure`` -> Matplotlib figure

No module here opens files, databases or networks.
"""
