// Copyright 2018 The Kubeflow Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	apiv2 "github.com/kubeflow/pipelines/backend/api/v2/go_client"
	"github.com/kubeflow/pipelines/backend/src/apiserver/common"
	"github.com/kubeflow/pipelines/backend/src/apiserver/model"
	"github.com/kubeflow/pipelines/backend/src/apiserver/resource"
	"github.com/kubeflow/pipelines/backend/src/apiserver/storage"
	"github.com/kubeflow/pipelines/backend/src/common/util"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
	authorizationv1 "k8s.io/api/authorization/v1"
	"sigs.k8s.io/yaml"
)

func createJobServer(resourceManager *resource.ResourceManager) *JobServer {
	return &JobServer{
		BaseJobServer: &BaseJobServer{
			resourceManager: resourceManager,
			options: &JobServerOptions{
				CollectMetrics: false,
			},
		},
	}
}

// jobTestHelloWorldSpec returns the v2 hello-world pipeline spec as a struct.
func jobTestHelloWorldSpec() *structpb.Struct {
	pipelineSpecStruct := &structpb.Struct{}
	yaml.Unmarshal([]byte(v2SpecHelloWorld), pipelineSpecStruct)
	return pipelineSpecStruct
}

// jobTestWorldParams returns the runtime parameters used by the recurring-run tests.
func jobTestWorldParams() map[string]*structpb.Value {
	return map[string]*structpb.Value{
		"param1": structpb.NewStringValue("world"),
	}
}

// jobTestCronTrigger returns the "1 * * * *" cron trigger used by the recurring-run tests.
func jobTestCronTrigger() *apiv2.Trigger {
	return &apiv2.Trigger{
		Trigger: &apiv2.Trigger_CronSchedule{CronSchedule: &apiv2.CronSchedule{
			StartTime: timestamppb.New(time.Unix(1, 0)),
			Cron:      "1 * * * *",
		}},
	}
}

// jobTestRuntimeConfig returns the runtime config used by the recurring-run tests.
func jobTestRuntimeConfig() *apiv2.RuntimeConfig {
	return &apiv2.RuntimeConfig{
		PipelineRoot: "model-pipeline-root",
		Parameters:   jobTestWorldParams(),
	}
}

// jobTestRecurringRunRequest returns the recurring run submitted in create requests.
func jobTestRecurringRunRequest(pipelineSpecStruct *structpb.Struct, experimentID string) *apiv2.RecurringRun {
	return &apiv2.RecurringRun{
		DisplayName:    "recurring_run_1",
		Mode:           apiv2.RecurringRun_ENABLE,
		MaxConcurrency: 1,
		Trigger:        jobTestCronTrigger(),
		PipelineSource: &apiv2.RecurringRun_PipelineSpec{PipelineSpec: pipelineSpecStruct},
		RuntimeConfig:  jobTestRuntimeConfig(),
		ExperimentId:   experimentID,
	}
}

// jobTestExpectedRecurringRun returns the recurring run expected back from the server
// for a request built by jobTestRecurringRunRequest.
func jobTestExpectedRecurringRun(pipelineSpecStruct *structpb.Struct, experimentID string) *apiv2.RecurringRun {
	return &apiv2.RecurringRun{
		RecurringRunId: "123e4567-e89b-12d3-a456-426655440000",
		DisplayName:    "recurring_run_1",
		ServiceAccount: "pipeline-runner",
		Mode:           apiv2.RecurringRun_ENABLE,
		Namespace:      "ns1",
		MaxConcurrency: 1,
		Trigger:        jobTestCronTrigger(),
		CreatedAt:      timestamppb.New(time.Unix(2, 0)),
		UpdatedAt:      timestamppb.New(time.Unix(2, 0)),
		PipelineSource: &apiv2.RecurringRun_PipelineSpec{PipelineSpec: pipelineSpecStruct},
		RuntimeConfig:  jobTestRuntimeConfig(),
		Status:         apiv2.RecurringRun_ENABLED,
		ExperimentId:   experimentID,
	}
}

// jobTestUserContext returns an incoming context carrying the given IAP user identity.
func jobTestUserContext(identity string) context.Context {
	md := metadata.New(map[string]string{
		common.GoogleIAPUserIdentityHeader: common.GoogleIAPUserIdentityPrefix + identity,
	})
	return metadata.NewIncomingContext(context.Background(), md)
}

// jobTestCreatePrivatePipelineVersion creates a private pipeline owned by namespace ns2
// together with one of its versions, and returns both.
func jobTestCreatePrivatePipelineVersion(t *testing.T, clients *resource.FakeClientManager, manager *resource.ResourceManager) (*model.Pipeline, *model.PipelineVersion) {
	t.Helper()
	privatePipeline, err := manager.CreatePipeline(&model.Pipeline{Name: "private-pipeline", Namespace: "ns2"})
	require.NoError(t, err)
	pipelineStore, ok := clients.PipelineStore().(*storage.PipelineStore)
	require.True(t, ok)
	pipelineStore.SetUUIDGenerator(util.NewFakeUUIDGeneratorOrFatal(NonDefaultFakeUUID, nil))
	privateVersion, err := manager.CreatePipelineVersion(&model.PipelineVersion{
		Name:         "private-version",
		PipelineId:   privatePipeline.UUID,
		PipelineSpec: model.LargeText(testIRPipeline),
	})
	require.NoError(t, err)
	require.NotEqual(t, privatePipeline.UUID, privateVersion.UUID)
	return privatePipeline, privateVersion
}

func TestListRecurringRuns_MultiUser(t *testing.T) {
	viper.Set(common.MultiUserMode, "true")
	defer viper.Set(common.MultiUserMode, "false")
	ctx := jobTestUserContext("user@google.com")

	clients, manager, experiment := initWithExperiment(t)
	defer clients.Close()
	server := createJobServer(manager)

	pipelineSpecStruct := jobTestHelloWorldSpec()

	apiRecurringRun := jobTestRecurringRunRequest(pipelineSpecStruct, experiment.UUID)

	_, err := server.CreateRecurringRun(ctx, &apiv2.CreateRecurringRunRequest{RecurringRun: apiRecurringRun})
	assert.Nil(t, err)

	expectedRecurringRun := jobTestExpectedRecurringRun(pipelineSpecStruct, experiment.UUID)

	expectedRecurringRunsList := []*apiv2.RecurringRun{expectedRecurringRun}

	// List API should fail in multi-user mode for empty requests
	actualRecurringRunsList, err := server.ListRecurringRuns(ctx, &apiv2.ListRecurringRunsRequest{})
	assert.NotNil(t, err)
	assert.Nil(t, actualRecurringRunsList)

	actualRecurringRunsList2, err := server.ListRecurringRuns(ctx, &apiv2.ListRecurringRunsRequest{
		ExperimentId: experiment.UUID,
	})
	actualRecurringRunsList2.RecurringRuns[0].RuntimeConfig.Parameters = jobTestWorldParams()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(actualRecurringRunsList2.RecurringRuns))
	assert.Equal(t, expectedRecurringRunsList, actualRecurringRunsList2.RecurringRuns)
}

func TestCreateJob_PrivatePipelineVersionUnauthorized(t *testing.T) {
	viper.Set(common.MultiUserMode, "true")
	t.Cleanup(func() { viper.Set(common.MultiUserMode, "false") })
	clients, manager, experiment := initWithExperiment(t)
	defer clients.Close()
	privatePipeline, privateVersion := jobTestCreatePrivatePipelineVersion(t, clients, manager)

	reviewClient := &recordingSubjectAccessReviewClient{
		authorize: func(attributes authorizationv1.ResourceAttributes) bool {
			return attributes.Resource != common.RbacResourceTypePipelines
		},
	}
	clients.SubjectAccessReviewClientFake = reviewClient
	manager = resource.NewResourceManager(clients, &resource.ResourceManagerOptions{CollectMetrics: false})
	ctx := jobTestUserContext("user@google.com")

	server := createJobServer(manager)
	_, err := server.createJob(ctx, &model.Job{
		DisplayName:  "private-pipeline-job",
		ExperimentId: experiment.UUID,
		Namespace:    experiment.Namespace,
		PipelineSpec: model.PipelineSpec{PipelineVersionId: privateVersion.UUID},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "PermissionDenied")
	require.Len(t, reviewClient.requests, 2)
	assert.Equal(t, authorizationv1.ResourceAttributes{
		Namespace: "ns2",
		Verb:      common.RbacResourceVerbGet,
		Group:     common.RbacPipelinesGroup,
		Version:   common.RbacPipelinesVersion,
		Resource:  common.RbacResourceTypePipelines,
		Name:      privatePipeline.Name,
	}, reviewClient.requests[1])
}

func TestCreateJob_PrivatePipelineVersionMustMatchDestinationNamespace(t *testing.T) {
	viper.Set(common.MultiUserMode, "true")
	t.Cleanup(func() { viper.Set(common.MultiUserMode, "false") })
	clients, manager, experiment := initWithExperiment(t)
	defer clients.Close()
	_, privateVersion := jobTestCreatePrivatePipelineVersion(t, clients, manager)

	// Model the scheduled-workflow controller, whose cluster-wide pipeline read
	// permission must not let a namespaced recurring-run resource reference a
	// different tenant's private pipeline.
	reviewClient := &recordingSubjectAccessReviewClient{allowed: true}
	clients.SubjectAccessReviewClientFake = reviewClient
	manager = resource.NewResourceManager(clients, &resource.ResourceManagerOptions{CollectMetrics: false})
	ctx := jobTestUserContext("system:serviceaccount:kubeflow:ml-pipeline-scheduledworkflow")

	server := createJobServer(manager)
	_, err := server.createJob(ctx, &model.Job{
		DisplayName:  "cross-namespace-pipeline-job",
		ExperimentId: experiment.UUID,
		Namespace:    experiment.Namespace,
		PipelineSpec: model.PipelineSpec{PipelineVersionId: privateVersion.UUID},
	})
	require.Error(t, err)
	assert.True(t, util.IsUserErrorCodeMatch(err, codes.PermissionDenied))
	assert.Contains(t, err.Error(), "private pipeline can only be referenced")
	require.Len(t, reviewClient.requests, 2)
	assert.Equal(t, common.RbacResourceTypeJobs, reviewClient.requests[0].Resource)
	assert.Equal(t, common.RbacResourceTypePipelines, reviewClient.requests[1].Resource)
}

func TestCreateRecurringRun(t *testing.T) {
	_, recurringRun := jobTestServerWithRecurringRun(t)

	expectedRecurringRun := jobTestExpectedRecurringRun(jobTestHelloWorldSpec(), "123e4567-e89b-12d3-a456-426655440000")
	recurringRun.RuntimeConfig.Parameters = jobTestWorldParams()
	assert.Equal(t, expectedRecurringRun, recurringRun)
}

func TestGetRecurringRun(t *testing.T) {
	server, createdRecurringRun := jobTestServerWithRecurringRun(t)

	expectedRecurringRun := jobTestExpectedRecurringRun(jobTestHelloWorldSpec(), "123e4567-e89b-12d3-a456-426655440000")

	recurringRun, err := server.GetRecurringRun(context.Background(), &apiv2.GetRecurringRunRequest{RecurringRunId: createdRecurringRun.RecurringRunId})
	assert.Nil(t, err)
	recurringRun.RuntimeConfig.Parameters = jobTestWorldParams()
	assert.Equal(t, expectedRecurringRun, recurringRun)
}

func TestListRecurringRuns(t *testing.T) {
	clients, manager, experiment := initWithExperiment(t)
	defer clients.Close()
	server := createJobServer(manager)

	pipelineSpecStruct := jobTestHelloWorldSpec()

	apiRecurringRun := jobTestRecurringRunRequest(pipelineSpecStruct, experiment.UUID)

	_, err := server.CreateRecurringRun(context.Background(), &apiv2.CreateRecurringRunRequest{RecurringRun: apiRecurringRun})
	assert.Nil(t, err)

	expectedRecurringRun := jobTestExpectedRecurringRun(pipelineSpecStruct, experiment.UUID)

	expectedRecurringRunsList := []*apiv2.RecurringRun{expectedRecurringRun}

	actualRecurringRunsList, err := server.ListRecurringRuns(context.Background(), &apiv2.ListRecurringRunsRequest{})
	assert.Nil(t, err)
	assert.Equal(t, 1, len(actualRecurringRunsList.RecurringRuns))
	actualRecurringRunsList.RecurringRuns[0].RuntimeConfig.Parameters = jobTestWorldParams()
	assert.Equal(t, expectedRecurringRunsList, actualRecurringRunsList.RecurringRuns)

	actualRecurringRunsList2, err := server.ListRecurringRuns(context.Background(), &apiv2.ListRecurringRunsRequest{
		ExperimentId: experiment.UUID,
	})
	actualRecurringRunsList2.RecurringRuns[0].RuntimeConfig.Parameters = jobTestWorldParams()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(actualRecurringRunsList2.RecurringRuns))
	assert.Equal(t, expectedRecurringRunsList, actualRecurringRunsList2.RecurringRuns)
}

// jobTestServerWithRecurringRun returns a job server that already holds one
// recurring run created from the hello-world spec in the default experiment.
func jobTestServerWithRecurringRun(t *testing.T) (*JobServer, *apiv2.RecurringRun) {
	t.Helper()
	clients, manager, _ := initWithExperiment(t)
	t.Cleanup(func() { _ = clients.Close() })
	server := createJobServer(manager)

	apiRecurringRun := jobTestRecurringRunRequest(jobTestHelloWorldSpec(), "123e4567-e89b-12d3-a456-426655440000")

	createdRecurringRun, err := server.CreateRecurringRun(context.Background(), &apiv2.CreateRecurringRunRequest{RecurringRun: apiRecurringRun})
	assert.Nil(t, err)
	return server, createdRecurringRun
}

func TestEnableRecurringRun(t *testing.T) {
	server, createdRecurringRun := jobTestServerWithRecurringRun(t)

	_, err := server.EnableRecurringRun(context.Background(), &apiv2.EnableRecurringRunRequest{RecurringRunId: createdRecurringRun.RecurringRunId})
	assert.Nil(t, err)
}

func TestDisableRecurringRun(t *testing.T) {
	server, createdRecurringRun := jobTestServerWithRecurringRun(t)

	_, err := server.DisableRecurringRun(context.Background(), &apiv2.DisableRecurringRunRequest{RecurringRunId: createdRecurringRun.RecurringRunId})
	assert.Nil(t, err)
}

func TestDeleteRecurringRun(t *testing.T) {
	server, createdRecurringRun := jobTestServerWithRecurringRun(t)

	_, err := server.DeleteRecurringRun(context.Background(), &apiv2.DeleteRecurringRunRequest{RecurringRunId: createdRecurringRun.RecurringRunId})
	assert.Nil(t, err)

	// Verify the recurring run is gone.
	_, err = server.GetRecurringRun(context.Background(), &apiv2.GetRecurringRunRequest{RecurringRunId: createdRecurringRun.RecurringRunId})
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "not found")
}

func TestJobServer_CreateRecurringRun_NamespaceResolution(t *testing.T) {
	viper.Set(common.MultiUserMode, "true")
	t.Cleanup(func() { viper.Set(common.MultiUserMode, "false") })

	pipelineSpecStruct := &structpb.Struct{}
	require.NoError(t, yaml.Unmarshal([]byte(v2SpecHelloWorld), pipelineSpecStruct))

	newRecurringRun := func(namespace string) *apiv2.RecurringRun {
		return &apiv2.RecurringRun{
			DisplayName:    "job1",
			Namespace:      namespace,
			Mode:           apiv2.RecurringRun_ENABLE,
			MaxConcurrency: 1,
			Trigger:        jobTestCronTrigger(),
			PipelineSource: &apiv2.RecurringRun_PipelineSpec{PipelineSpec: pipelineSpecStruct},
			RuntimeConfig: &apiv2.RuntimeConfig{
				Parameters: jobTestWorldParams(),
			},
		}
	}

	tests := []struct {
		name          string
		request       *apiv2.CreateRecurringRunRequest
		wantNamespace string
		wantErrMsg    string
	}{
		{
			name:          "namespace on the recurring run body",
			request:       &apiv2.CreateRecurringRunRequest{RecurringRun: newRecurringRun("ns1")},
			wantNamespace: "ns1",
		},
		{
			name:          "namespace from the request (?namespace=)",
			request:       &apiv2.CreateRecurringRunRequest{RecurringRun: newRecurringRun(""), Namespace: "ns1"},
			wantNamespace: "ns1",
		},
		{
			name:          "recurring run body wins over the request",
			request:       &apiv2.CreateRecurringRunRequest{RecurringRun: newRecurringRun("ns1"), Namespace: "ns2"},
			wantNamespace: "ns1",
		},
		{
			name:       "neither is set",
			request:    &apiv2.CreateRecurringRunRequest{RecurringRun: newRecurringRun("")},
			wantErrMsg: "a recurring run cannot have an empty namespace in multi-user mode",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A real UUID generator: the constant-UUID fake collides on the
			// primary key when a second experiment is created, which surfaces
			// misleadingly as a duplicate-name error.
			initEnvVars()
			clients, err := resource.NewFakeClientManager(util.NewFakeTimeForEpoch(), util.NewUUIDGenerator())
			require.NoError(t, err)
			defer clients.Close()
			manager := resource.NewResourceManager(clients, &resource.ResourceManagerOptions{CollectMetrics: false})
			server := createJobServer(manager)
			ctx := jobTestUserContext("user@google.com")

			got, err := server.CreateRecurringRun(ctx, tt.request)
			if tt.wantErrMsg != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrMsg)
				return
			}
			require.NoError(t, err)

			// The recurring run has no experiment of its own, so it must land in
			// the default experiment of the resolved namespace.
			experiment, err := manager.GetExperiment(got.GetExperimentId())
			require.NoError(t, err)
			assert.Equal(t, tt.wantNamespace, experiment.Namespace)
			assert.Equal(t, "Default", experiment.Name)
		})
	}
}
