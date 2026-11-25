"""Repositories, one module per aggregate.

Functions take a ``Conn`` (the ``Database`` or an open ``Transaction``) and
return plain row dicts; the caller owns the transaction boundary.
"""
