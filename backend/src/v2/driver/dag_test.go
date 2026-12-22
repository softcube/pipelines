// Copyright 2025 The Kubeflow Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package driver

import (
	"context"
	"testing"

	"github.com/kubeflow/pipelines/api/v2alpha1/go/pipelinespec"
	"github.com/kubeflow/pipelines/backend/src/v2/common/plugins"
	"github.com/kubeflow/pipelines/backend/src/v2/metadata"
	pb "github.com/kubeflow/pipelines/third_party/ml-metadata/go/ml_metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

func Test_validateDAG(t *testing.T) {
	tests := []struct {
		name    string
		opts    Options
		wantErr bool
		errMsg  string
	}{
		{
			name: "container spec present returns error",
			opts: Options{
				Container: &pipelinespec.PipelineDeploymentConfig_PipelineContainerSpec{
					Image: "test-image",
				},
			},
			wantErr: true,
			errMsg:  "container spec is unnecessary",
		},
		{
			name: "missing pipeline name returns error",
			opts: Options{
				PipelineName: "",
			},
			wantErr: true,
			errMsg:  "pipeline name is required",
		},
		{
			name: "missing run ID returns error",
			opts: Options{
				PipelineName: "pipeline-1",
				RunID:        "",
			},
			wantErr: true,
			errMsg:  "KFP run ID is required",
		},
		{
			name: "missing component spec returns error",
			opts: Options{
				PipelineName: "pipeline-1",
				RunID:        "run-1",
				Component:    nil,
			},
			wantErr: true,
			errMsg:  "component spec is required",
		},
		{
			name: "missing task spec returns error",
			opts: Options{
				PipelineName: "pipeline-1",
				RunID:        "run-1",
				Component:    &pipelinespec.ComponentSpec{},
				Task:         nil,
			},
			wantErr: true,
			errMsg:  "task spec is required",
		},
		{
			name: "missing DAG execution ID returns error",
			opts: Options{
				PipelineName:   "pipeline-1",
				RunID:          "run-1",
				Component:      &pipelinespec.ComponentSpec{},
				Task:           &pipelinespec.PipelineTaskSpec{TaskInfo: &pipelinespec.PipelineTaskInfo{Name: "task-1"}},
				DAGExecutionID: 0,
			},
			wantErr: true,
			errMsg:  "DAG execution ID is required",
		},
		{
			name: "valid DAG options pass validation",
			opts: Options{
				PipelineName:   "pipeline-1",
				RunID:          "run-1",
				Component:      &pipelinespec.ComponentSpec{},
				Task:           &pipelinespec.PipelineTaskSpec{TaskInfo: &pipelinespec.PipelineTaskInfo{Name: "task-1"}},
				DAGExecutionID: 1,
			},
			wantErr: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateDAG(test.opts)
			if test.wantErr {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), test.errMsg)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestDAG_RepeatedDriverReusesExecution(t *testing.T) {
	for _, test := range []struct {
		name           string
		dagID          int64
		taskName       string
		iterationIndex int
		executionName  string
	}{
		{"non-iteration", 55, "condition-1", -1, "dag/55/condition-1/-1"},
		{"different parent DAG", 56, "condition-1", -1, "dag/56/condition-1/-1"},
		{"task name from task info", 55, "", -1, "dag/55/display-name/-1"},
		{"first iteration", 55, "for-loop-1", 0, "dag/55/for-loop-1/0"},
		{"second iteration", 55, "for-loop-1", 1, "dag/55/for-loop-1/1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			mockSvc := &MockMetadataClient{
				GetContextByTypeAndNameFunc: func(ctx context.Context, in *pb.GetContextByTypeAndNameRequest, opts ...grpc.CallOption) (*pb.GetContextByTypeAndNameResponse, error) {
					return &pb.GetContextByTypeAndNameResponse{Context: &pb.Context{Id: new(int64(1))}}, nil
				},
				GetExecutionsByIDFunc: func(ctx context.Context, in *pb.GetExecutionsByIDRequest, opts ...grpc.CallOption) (*pb.GetExecutionsByIDResponse, error) {
					inputs, err := structpb.NewStruct(map[string]any{"item": []any{"first", "second"}})
					require.NoError(t, err)
					return &pb.GetExecutionsByIDResponse{Executions: []*pb.Execution{{
						Id: &in.ExecutionIds[0],
						CustomProperties: map[string]*pb.Value{
							"inputs": {Value: &pb.Value_StructValue{StructValue: inputs}},
						},
					}}}, nil
				},
				PutExecutionFunc: func(ctx context.Context, in *pb.PutExecutionRequest, opts ...grpc.CallOption) (*pb.PutExecutionResponse, error) {
					require.Equal(t, test.executionName, in.GetExecution().GetName())
					return nil, status.Error(codes.AlreadyExists, "execution already exists")
				},
				GetExecutionByTypeAndNameFunc: func(ctx context.Context, in *pb.GetExecutionByTypeAndNameRequest, opts ...grpc.CallOption) (*pb.GetExecutionByTypeAndNameResponse, error) {
					require.Equal(t, test.executionName, in.GetExecutionName())
					require.Equal(t, string(metadata.DagExecutionTypeName), in.GetTypeName())
					return &pb.GetExecutionByTypeAndNameResponse{Execution: &pb.Execution{Id: new(int64(1234))}}, nil
				},
			}

			execution, err := DAG(context.Background(), dagOptions(test.dagID, test.taskName, test.iterationIndex), metadata.NewTestClient(mockSvc))

			require.NoError(t, err)
			assert.Equal(t, int64(1234), execution.ID)
		})
	}
}

func TestDAG_CreateExecutionErrors(t *testing.T) {
	for _, test := range []struct {
		name      string
		createErr error
		wantErr   string
	}{
		{"create fails", status.Error(codes.Internal, "database connection failed"), "database connection failed"},
		{"lookup finds nothing", status.Error(codes.AlreadyExists, "execution already exists"), "failed to lookup existing execution"},
	} {
		t.Run(test.name, func(t *testing.T) {
			mockSvc := &MockMetadataClient{
				GetContextByTypeAndNameFunc: func(ctx context.Context, in *pb.GetContextByTypeAndNameRequest, opts ...grpc.CallOption) (*pb.GetContextByTypeAndNameResponse, error) {
					return &pb.GetContextByTypeAndNameResponse{Context: &pb.Context{Id: new(int64(1))}}, nil
				},
				GetExecutionsByIDFunc: func(ctx context.Context, in *pb.GetExecutionsByIDRequest, opts ...grpc.CallOption) (*pb.GetExecutionsByIDResponse, error) {
					return &pb.GetExecutionsByIDResponse{Executions: []*pb.Execution{{Id: &in.ExecutionIds[0]}}}, nil
				},
				PutExecutionFunc: func(ctx context.Context, in *pb.PutExecutionRequest, opts ...grpc.CallOption) (*pb.PutExecutionResponse, error) {
					return nil, test.createErr
				},
			}

			_, err := DAG(context.Background(), dagOptions(55, "condition-1", -1), metadata.NewTestClient(mockSvc))

			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

func dagOptions(parentDAGID int64, taskName string, iterationIndex int) Options {
	task := &pipelinespec.PipelineTaskSpec{TaskInfo: &pipelinespec.PipelineTaskInfo{Name: "display-name"}}
	if iterationIndex >= 0 {
		task.Iterator = &pipelinespec.PipelineTaskSpec_ParameterIterator{
			ParameterIterator: &pipelinespec.ParameterIteratorSpec{ItemInput: "item"},
		}
	}
	return Options{
		PipelineName:   "pipeline-1",
		RunID:          "run-1",
		TaskName:       taskName,
		IterationIndex: iterationIndex,
		DAGExecutionID: parentDAGID,
		Component: &pipelinespec.ComponentSpec{
			Implementation: &pipelinespec.ComponentSpec_Dag{Dag: &pipelinespec.DagSpec{}},
		},
		Task:             task,
		PluginDispatcher: plugins.NoOpDispatcher{},
	}
}
