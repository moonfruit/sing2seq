package boxapi

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

// This optional check detects drift while keeping the CLI build independent
// of the full sing-box module and its platform-specific dependencies.
func TestForkProtocol(t *testing.T) {
	root := os.Getenv("SING_BOX_SRC")
	if root == "" {
		t.Skip("set SING_BOX_SRC to verify against the fork")
	}
	descriptor := filepath.Join(t.TempDir(), "fork.pb")
	cmd := exec.Command("protoc", "-I", ".", "--descriptor_set_out="+descriptor, "daemon/started_service.proto")
	cmd.Dir = root
	if msg, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(err, string(msg))
	}
	data, err := os.ReadFile(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(data, &set); err != nil {
		t.Fatal(err)
	}
	target := set.File[0]
	local := protodesc.ToFileDescriptorProto(File_internal_boxapi_traffic_proto)
	if target.GetPackage() != local.GetPackage() {
		t.Fatal("gRPC package mismatch")
	}
	for _, msg := range local.MessageType {
		var found bool
		for _, full := range target.MessageType {
			if msg.GetName() != full.GetName() {
				continue
			}
			found = true
			for _, field := range msg.Field {
				var match bool
				for _, candidate := range full.Field {
					if proto.Equal(field, candidate) {
						match = true
						break
					}
				}
				if !match {
					t.Errorf("incompatible field %s.%s", msg.GetName(), field.GetName())
				}
			}
		}
		if !found {
			t.Errorf("missing message %s", msg.GetName())
		}
	}
	for _, method := range local.Service[0].Method {
		found := false
		for _, service := range target.Service {
			if service.GetName() == local.Service[0].GetName() {
				for _, rpc := range service.Method {
					if proto.Equal(method, rpc) {
						found = true
					}
				}
			}
		}
		if !found {
			t.Errorf("incompatible method %s", method.GetName())
		}
	}
	for _, expected := range local.EnumType {
		found := false
		for _, enum := range target.EnumType {
			if proto.Equal(expected, enum) {
				found = true
			}
		}
		if !found {
			t.Errorf("incompatible enum %s", expected.GetName())
		}
	}
}
