# Qualified station deployments

## Provider and store contract

Install the integration in trusted station code. Construct SiteDeviceExecutor with the station path, project workspace, revision and StationProvider. The provider owns the canonical StationStore path and the digest of the site's approved qualification record. For a signed release, compose the same device engine with ProtectedFleetExecutor and a SafetyInterlock supplied by the independent station controller.

admit(plan, operation) must check the precise station, topology, Core/SDK revisions, device and firmware digests, approved transport, deployment mode, requested operation and applicable hardware gates. It returns the pinned qualification digest only while that authorization remains valid. A physical station must not load providers or approvals from a project file.

observe(station_id, uid, power_domain, safety_domain) reads fresh independent voltage and inhibit feedback. Timestamps use the Host monotonic clock. Hardware holds persist across host loss. The interlock binding identifies a single controller and safety domain. observe() returns its verified run, manifest and phase; conditional hold and release compare the prior observed state. Loss of proof blocks a mutation. The journal binds feedback to the original task and attempt. The provider and transport are separate trust boundaries.

Serial and CAN sessions require a read-back UID matching expected_uid. Stable-power targets declare power_domain, safety_domain and power_effect=stable. Shared CAN resources are exclusive across the interface. A route with power interruption effects requires independent hardware assurance and a future qualified topology contract. A fresh UID observation does not authenticate a hostile peer.

## Prior records and normal entries

The Native and software PTY paths are available through uff-job device-plan, device-run and device-resume. Use --help for the exact parameters. A submission requires the exact plan digest, operator, expiry and request key. Fleet commands retain signed order and global preparation barriers. The managed marker fences legacy writers and binds the StationStore even after the process exits. Project journals retain their original Job IDs; resume or abort a pending old Job from its original project before switching authority. Since RC8 unresolved legacy project paths are also registered at the station before the first mutation. Inventory pre-RC8 project journals during station commissioning.

## Qualification

Host tests exercise a pair of C Native peers through pySerial PTYs, separate UIDs, one shared power domain and a synthetic independent controller. They cover stage and final readback, lost feedback, wrong UID and conflicting store paths. The reference distribution supplies no physical controller driver or site qualification receipt. H1–H7 require boards, measured power, bus evidence or the actual station as applicable.


Legacy physical jobs record an optional UID read on the original session. Resuming or aborting requires the original UID on the current connection. Historical jobs without that observation remain inspectable and block automatic cutover. Inventory every project that used a pre-upgrade station before commissioning its station database.

RC9 also enforces an explicitly configured expected UID on legacy preflight, single-device writes and fleet sessions. A physical station declaring qualification, power effects, power domains or safety domains requires the managed provider for writes. Legacy observation and history remain available.

The admission boundary covers station-aware applications and `Station.write_session`. Low-level protocol clients with direct OS port access operate outside the station coordinator. On a commissioned station restrict raw transport and interlock permissions to the designated station authority.
