package cliparams_test

import (
	"fmt"

	"github.com/apstndb/memebridge/cliparams"
)

func ExampleParseAssignments() {
	// Each argument is the complete value of one --param flag.
	args := []string{"arr=[1, 2]", "pair=STRUCT(3 AS x, 4 AS y)", "s='a,b'"}
	params, err := cliparams.ParseAssignments(args, cliparams.WithSeparator("="))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(params["arr"].Type.GetCode(), len(params["arr"].Value.GetListValue().GetValues()))
	fmt.Println(params["pair"].Type.GetCode(), len(params["pair"].Value.GetListValue().GetValues()))
	fmt.Println(params["s"].Type.GetCode(), params["s"].Value.GetStringValue())
	// Output:
	// ARRAY 2
	// STRUCT 2
	// STRING a,b
}
