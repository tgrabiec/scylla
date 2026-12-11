Nodetool decommissionrack
=========================

Clusters created with ScyllaDB 2027.1 or later create ``audit`` and system keyspaces on tablets.
There, they replicate to every rack of their datacenters, and decommissioning or removing a rack or
a datacenter fails while they list its racks. Running ``decommissionrack`` removes the rack from the
replication of those keyspaces, so that the rack's nodes can be decommissioned or removed
afterwards. It returns once the replicas are removed. The command doesn't decommission the rack's
nodes. Where the keyspaces use vnodes, the command changes nothing.

The command fails while a user keyspace still replicates to the rack. Remove the rack from those
keyspaces with ``ALTER KEYSPACE`` first. A pending addition of the rack to those keyspaces, by the
rack's first node joining, ends without adding the rack.

Running the command again for the same rack is harmless.

See :ref:`Replication of the Audit Table <audit-table-replication>`.

Usage
--------

Provide the datacenter and the rack you want to decommission.

.. code-block:: console

    nodetool decommissionrack <datacenter> <rack>

Example:

.. code-block:: console

    nodetool decommissionrack dc1 rack3
    nodetool decommission

Run ``nodetool decommission`` on every node of the rack afterwards.

.. include:: nodetool-index.rst
