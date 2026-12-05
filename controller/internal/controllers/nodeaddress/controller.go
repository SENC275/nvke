// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package nodeaddress coordinates database addressing with validated VXNIP worker moves.
package nodeaddress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvke/controller/internal/config"
	"github.com/dsx-ai-factory/nvke/controller/internal/controllers/dbreconcile"
	"github.com/dsx-ai-factory/nvke/controller/internal/controllers/dbreconcile/dbwrapper"
	dbfilters "github.com/dsx-ai-factory/nvke/controller/internal/controllers/dbreconcile/filters"
	"github.com/dsx-ai-factory/nvke/controller/internal/db"
	"github.com/dsx-ai-factory/nvke/controller/internal/keys"
)

const (
	// CapableAnnotation is advertised only after verifying the NVKE/CAPI binding.
	CapableAnnotation = "nvke.nvidia.com/address-recovery-capable"
	// RequestAnnotation binds a request to the original infrastructure allocation.
	RequestAnnotation = "vxnip.nvke.dev/address-change"
	// ObservedAnnotation acknowledges a committed database address for this request.
	ObservedAnnotation = "nvke.nvidia.com/address-observed"
)

type addressRequest struct {
	ID       string `json:"id"`
	FromIP   string `json:"fromIP"`
	ToIP     string `json:"toIP"`
	OwnerUID string `json:"ownerUID"`
}

var recoveryID = regexp.MustCompile(`^[a-f0-9]{32}$`)

// Controller reconciles only completed worker allocations; control planes are excluded.
type Controller struct {
	database  *dbwrapper.DB
	client    client.Client
	namespace string
}

// NewController constructs the coordinated address observer without changing access policy.
func NewController(cfg config.Config, database *dbwrapper.DB, k8sClient client.Client) *Controller {
	return &Controller{database: database, client: k8sClient, namespace: cfg.ManagementNamespaceOrDefault()}
}

// SetupWithManager registers a periodic, database-backed worker reconciler.
func (c *Controller) SetupWithManager(mgr manager.Manager) error {
	return dbreconcile.AddController(mgr, dbreconcile.Controller{
		Name: "worker-address", Reconciler: c, Workers: 1,
		Sources: []dbreconcile.Source{dbwrapper.NewNodeSource(c.database, dbfilters.Node{Deleting: ptr.To(false)})},
	})
}

func eligible(node db.Node) bool {
	return !node.ControlPlane && node.Conditions.Provisioned.Status == db.ConditionStatusTrue &&
		node.Conditions.Joined.Status == db.ConditionStatusTrue &&
		node.Conditions.Deleting.Status != db.ConditionStatusTrue && node.Conditions.DeleteRequested.Status != db.ConditionStatusTrue
}

// Reconcile acknowledges address changes only after the database transaction commits.
func (c *Controller) Reconcile(ctx context.Context, key dbreconcile.Key) (reconcile.Result, error) {
	result := reconcile.Result{RequeueAfter: 10 * time.Second}
	node, err := c.database.GetNode(ctx, key.ID)
	if errors.Is(err, db.ErrNotFound) {
		return result, nil
	}
	if err != nil || !eligible(node) {
		return result, err
	}
	machine := &clusterv1.Machine{}
	if err := c.client.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: node.Name}, machine); err != nil {
		return result, client.IgnoreNotFound(err)
	}
	if !machine.DeletionTimestamp.IsZero() || keys.MachineHostID.Value(machine.Annotations) != node.ID.String() {
		return result, fmt.Errorf("worker address: CAPI machine identity differs")
	}
	ref := machine.Spec.InfrastructureRef
	if ref.APIGroup != "infrastructure.cluster.x-k8s.io" || ref.Kind != "VXNIPMachine" {
		return result, nil
	}
	infra := &unstructured.Unstructured{}
	infra.SetGroupVersionKind(schema.GroupVersionKind{Group: ref.APIGroup, Version: "v1alpha1", Kind: ref.Kind})
	if err := c.client.Get(ctx, client.ObjectKey{Namespace: machine.Namespace, Name: ref.Name}, infra); err != nil {
		return result, err
	}
	owned := false
	for _, owner := range infra.GetOwnerReferences() {
		owned = owned || owner.Kind == "Machine" && owner.UID == machine.UID && owner.Name == machine.Name
	}
	providerID, _, _ := unstructured.NestedString(infra.Object, "spec", "providerID")
	if !owned || !infra.GetDeletionTimestamp().IsZero() || providerID != "vxnip://"+string(infra.GetUID()) {
		return result, fmt.Errorf("worker address: infrastructure identity differs")
	}
	capability := "v1:" + node.ID.String() + ":" + string(machine.UID) + ":" + string(infra.GetUID())
	if err := c.annotate(ctx, infra, CapableAnnotation, capability); err != nil {
		return result, err
	}
	raw := infra.GetAnnotations()[RequestAnnotation]
	if raw == "" {
		return result, nil
	}
	var request addressRequest
	if err := json.Unmarshal([]byte(raw), &request); err != nil {
		return result, fmt.Errorf("worker address: invalid recovery request: %w", err)
	}
	if err := c.validateRequest(ctx, infra, node, request); err != nil {
		return result, err
	}
	if err := c.commit(ctx, node, request); err != nil {
		return result, err
	}
	return result, c.annotate(ctx, infra, ObservedAnnotation, request.ID+":"+request.ToIP)
}

func (c *Controller) validateRequest(ctx context.Context, infra *unstructured.Unstructured, node db.Node, request addressRequest) error {
	from, fromErr := netip.ParseAddr(request.FromIP)
	to, toErr := netip.ParseAddr(request.ToIP)
	if !recoveryID.MatchString(request.ID) || fromErr != nil || toErr != nil || !from.Is4() || !to.Is4() ||
		!from.IsGlobalUnicast() || !to.IsGlobalUnicast() || from == to || request.OwnerUID != string(infra.GetUID()) ||
		(node.IP != request.FromIP && node.IP != request.ToIP) {
		return fmt.Errorf("worker address: recovery request identity differs")
	}
	addresses, _, _ := unstructured.NestedSlice(infra.Object, "status", "addresses")
	matched := false
	for _, value := range addresses {
		address, ok := value.(map[string]any)
		matched = matched || ok && address["type"] == "InternalIP" && address["address"] == request.ToIP
	}
	if !matched {
		return fmt.Errorf("worker address: infrastructure address has not been prepared")
	}
	hostName, _, _ := unstructured.NestedString(infra.Object, "spec", "hostRef")
	host := &unstructured.Unstructured{}
	host.SetGroupVersionKind(schema.GroupVersionKind{Group: "vxnip.infrastructure.cluster.x-k8s.io", Version: "v1alpha1", Kind: "VXNIPHost"})
	if err := c.client.Get(ctx, client.ObjectKey{Name: hostName}, host); err != nil {
		return err
	}
	claim, _, _ := unstructured.NestedString(host.Object, "status", "claim", "uid")
	candidate, _, _ := unstructured.NestedString(host.Object, "status", "reportedNodeIP")
	recovery, _, _ := unstructured.NestedStringMap(host.Object, "status", "addressRecovery")
	if claim != request.OwnerUID || candidate != request.ToIP || recovery["id"] != request.ID ||
		recovery["ownerUID"] != request.OwnerUID || recovery["fromIP"] != request.FromIP || recovery["toIP"] != request.ToIP ||
		(recovery["phase"] != "Prepared" && recovery["phase"] != "Applied" && recovery["phase"] != "Verified") {
		return fmt.Errorf("worker address: authenticated Host recovery differs")
	}
	return nil
}

func (c *Controller) commit(ctx context.Context, original db.Node, request addressRequest) error {
	return c.database.RunInTx(ctx, func(ctx context.Context, tx db.Tx) error {
		node, err := tx.GetNodeForUpdate(ctx, original.ID)
		if err != nil {
			return err
		}
		if !eligible(node) || node.Name != original.Name || node.ClusterID != original.ClusterID ||
			(node.IP != request.FromIP && node.IP != request.ToIP) {
			return fmt.Errorf("worker address: node changed before commit")
		}
		peers, err := tx.ListNodes(ctx, db.NodeFilters{ClusterID: &node.ClusterID})
		if err != nil {
			return err
		}
		for _, peer := range peers {
			if peer.ID != node.ID && peer.IP == request.ToIP {
				return fmt.Errorf("worker address: address already belongs to another node")
			}
		}
		if node.IP == request.ToIP {
			return nil
		}
		node.IP = request.ToIP
		_, err = tx.UpdateNode(ctx, &node)
		return err
	})
}

func (c *Controller) annotate(ctx context.Context, object *unstructured.Unstructured, key, value string) error {
	if object.GetAnnotations()[key] == value {
		return nil
	}
	original := object.DeepCopy()
	annotations := object.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[key] = value
	object.SetAnnotations(annotations)
	if err := c.client.Patch(ctx, object, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		if apierrors.IsConflict(err) {
			return fmt.Errorf("worker address: infrastructure changed; retry: %w", err)
		}
		return err
	}
	return nil
}
