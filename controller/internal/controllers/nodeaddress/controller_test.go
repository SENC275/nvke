// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodeaddress

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/dsx-ai-factory/nvke/controller/internal/controllers/dbreconcile"
	"github.com/dsx-ai-factory/nvke/controller/internal/controllers/dbreconcile/dbwrapper"
	"github.com/dsx-ai-factory/nvke/controller/internal/db"
	"github.com/dsx-ai-factory/nvke/controller/internal/keys"
	"github.com/dsx-ai-factory/nvke/controller/internal/testutil"
)

func fixture(t *testing.T) (*Controller, db.Node, *unstructured.Unstructured, *testutil.MockDB, *testutil.MockTx) {
	t.Helper()
	node := db.Node{
		ID: uuid.New(), ClusterID: uuid.New(), Name: "worker-1", IP: "10.0.0.20",
		Conditions: db.NodeConditions{Provisioned: db.NewCondition(true, ""), Joined: db.NewCondition(true, "")},
	}
	parentUID, ownerUID := types.UID("parent-uid"), types.UID("allocation-uid")
	request := addressRequest{ID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", FromIP: node.IP, ToIP: "10.0.0.30", OwnerUID: string(ownerUID)}
	raw, err := json.Marshal(request)
	require.NoError(t, err)
	machine := &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{
			Name: node.Name, Namespace: "default", UID: parentUID,
			Annotations: map[string]string{keys.MachineHostID.String(): node.ID.String()},
		},
		Spec: clusterv1.MachineSpec{InfrastructureRef: clusterv1.ContractVersionedObjectReference{
			APIGroup: "infrastructure.cluster.x-k8s.io", Kind: "VXNIPMachine", Name: "worker-infra",
		}},
	}
	infra := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "infrastructure.cluster.x-k8s.io/v1alpha1", "kind": "VXNIPMachine",
		"metadata": map[string]any{
			"name": "worker-infra", "namespace": "default", "uid": string(ownerUID),
			"annotations": map[string]any{RequestAnnotation: string(raw)},
		},
		"spec":   map[string]any{"providerID": "vxnip://" + string(ownerUID), "hostRef": "host-a"},
		"status": map[string]any{"addresses": []any{map[string]any{"type": "InternalIP", "address": request.ToIP}}},
	}}
	infra.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: clusterv1.GroupVersion.String(), Kind: "Machine", Name: node.Name, UID: parentUID}})
	host := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "vxnip.infrastructure.cluster.x-k8s.io/v1alpha1", "kind": "VXNIPHost", "metadata": map[string]any{"name": "host-a"},
		"status": map[string]any{
			"claim": map[string]any{"uid": string(ownerUID)}, "reportedNodeIP": request.ToIP,
			"addressRecovery": map[string]any{"id": request.ID, "ownerUID": request.OwnerUID, "fromIP": request.FromIP, "toIP": request.ToIP, "phase": "Prepared"},
		},
	}}
	scheme := runtime.NewScheme()
	require.NoError(t, clusterv1.AddToScheme(scheme))
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(machine, infra, host).Build()
	database := &testutil.MockDB{}
	tx := &testutil.MockTx{}
	database.MockTx = tx
	database.On("GetNode", mock.Anything, node.ID).Return(node, nil)
	return &Controller{database: dbwrapper.New(database, nil), client: k8sClient, namespace: "default"}, node, infra, database, tx
}

func TestUnit_WorkerAddressAcknowledgedAfterDatabaseCommit(t *testing.T) {
	c, node, infra, database, tx := fixture(t)
	database.On("RunInTx", mock.Anything, mock.Anything).Return(nil).Once()
	tx.On("GetNodeForUpdate", mock.Anything, node.ID).Return(node, nil).Once()
	tx.On("ListNodes", mock.Anything, mock.Anything).Return([]db.Node{node}, nil).Once()
	tx.On("GetNode", mock.Anything, node.ID).Return(node, nil).Once()
	tx.On("UpdateNode", mock.Anything, mock.MatchedBy(func(value *db.Node) bool {
		return value.ID == node.ID && value.ClusterID == node.ClusterID && value.IP == "10.0.0.30" && value.Name == node.Name && !value.ControlPlane
	})).Return(node, nil).Once()
	_, err := c.Reconcile(t.Context(), dbreconcile.NodeKey(node.ID))
	require.NoError(t, err)
	require.NoError(t, c.client.Get(t.Context(), client.ObjectKeyFromObject(infra), infra))
	require.NotEmpty(t, infra.GetAnnotations()[CapableAnnotation])
	require.Equal(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:10.0.0.30", infra.GetAnnotations()[ObservedAnnotation])
	database.AssertExpectations(t)
	tx.AssertExpectations(t)
}

func TestUnit_FailedCommitHasNoAddressAcknowledgement(t *testing.T) {
	c, node, infra, database, tx := fixture(t)
	database.On("RunInTx", mock.Anything, mock.Anything).Return(errors.New("database unavailable")).Once()
	tx.On("GetNodeForUpdate", mock.Anything, node.ID).Return(node, errors.New("database unavailable")).Once()
	_, err := c.Reconcile(t.Context(), dbreconcile.NodeKey(node.ID))
	require.Error(t, err)
	require.NoError(t, c.client.Get(t.Context(), client.ObjectKeyFromObject(infra), infra))
	require.Empty(t, infra.GetAnnotations()[ObservedAnnotation])
	tx.AssertNotCalled(t, "UpdateNode", mock.Anything, mock.Anything)
}

func TestUnit_AddressRecoveryRejectsForeignAllocationAndUnpreparedAddress(t *testing.T) {
	for _, change := range []string{"claim", "address", "owner"} {
		t.Run(change, func(t *testing.T) {
			c, node, infra, database, _ := fixture(t)
			switch change {
			case "claim":
				host := &unstructured.Unstructured{}
				host.SetAPIVersion("vxnip.infrastructure.cluster.x-k8s.io/v1alpha1")
				host.SetKind("VXNIPHost")
				require.NoError(t, c.client.Get(t.Context(), client.ObjectKey{Name: "host-a"}, host))
				require.NoError(t, unstructured.SetNestedField(host.Object, "another-owner", "status", "claim", "uid"))
				require.NoError(t, c.client.Update(t.Context(), host))
			case "address":
				require.NoError(t, unstructured.SetNestedSlice(infra.Object, []any{}, "status", "addresses"))
				require.NoError(t, c.client.Update(t.Context(), infra))
			case "owner":
				infra.SetOwnerReferences(nil)
				require.NoError(t, c.client.Update(t.Context(), infra))
			}
			_, err := c.Reconcile(t.Context(), dbreconcile.NodeKey(node.ID))
			require.Error(t, err)
			database.AssertNotCalled(t, "RunInTx", mock.Anything, mock.Anything)
		})
	}
}

func TestUnit_ControlPlaneAndDeletingWorkersAreExcluded(t *testing.T) {
	for _, controlPlane := range []bool{true, false} {
		t.Run(fmtBool(controlPlane), func(t *testing.T) {
			node := db.Node{ID: uuid.New(), ControlPlane: controlPlane, Conditions: db.NodeConditions{
				Provisioned: db.NewCondition(true, ""), Joined: db.NewCondition(true, ""), Deleting: db.NewCondition(!controlPlane, ""),
			}}
			database := &testutil.MockDB{}
			database.On("GetNode", mock.Anything, node.ID).Return(node, nil).Once()
			c := &Controller{database: dbwrapper.New(database, nil)} // Any Kubernetes call would panic.
			_, err := c.Reconcile(context.Background(), dbreconcile.NodeKey(node.ID))
			require.NoError(t, err)
			database.AssertNotCalled(t, "RunInTx", mock.Anything, mock.Anything)
		})
	}
}

func fmtBool(value bool) string {
	if value {
		return "control-plane"
	}
	return "deleting-worker"
}
