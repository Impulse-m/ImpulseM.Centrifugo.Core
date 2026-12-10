package controlpb

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// TestDisconnectDeferClientRoundTrip checks that the defer client field survives both codecs, which the nodes use
// to exchange disconnect commands.
func TestDisconnectDeferClientRoundTrip(t *testing.T) {
	original := &Disconnect{
		User:        "42",
		Code:        3503,
		Reason:      "force disconnect",
		Client:      "client-1",
		DeferClient: "client-1",
	}

	t.Run("cfprotobuf", func(t *testing.T) {
		data, err := original.MarshalCF()
		require.NoError(t, err)
		var decoded Disconnect
		require.NoError(t, decoded.UnmarshalCF(data))
		require.Equal(t, "client-1", decoded.GetDeferClient())
		require.Equal(t, "client-1", decoded.GetClient())
	})

	t.Run("protobuf", func(t *testing.T) {
		data, err := proto.Marshal(original)
		require.NoError(t, err)
		var decoded Disconnect
		require.NoError(t, proto.Unmarshal(data, &decoded))
		require.Equal(t, "client-1", decoded.GetDeferClient())
		require.Equal(t, "client-1", decoded.GetClient())
	})
}

// TestDisconnectWithoutDeferClientDecodes checks that a disconnect command without the field decodes with an empty
// defer client, which is the behaviour of a command from a node which does not know the field.
func TestDisconnectWithoutDeferClientDecodes(t *testing.T) {
	original := &Disconnect{
		User: "42",
		Code: 3503,
	}

	t.Run("cfprotobuf", func(t *testing.T) {
		data, err := original.MarshalCF()
		require.NoError(t, err)
		var decoded Disconnect
		require.NoError(t, decoded.UnmarshalCF(data))
		require.Empty(t, decoded.GetDeferClient())
		require.Equal(t, "42", decoded.GetUser())
	})

	t.Run("protobuf", func(t *testing.T) {
		data, err := proto.Marshal(original)
		require.NoError(t, err)
		var decoded Disconnect
		require.NoError(t, proto.Unmarshal(data, &decoded))
		require.Empty(t, decoded.GetDeferClient())
		require.Equal(t, "42", decoded.GetUser())
	})
}
