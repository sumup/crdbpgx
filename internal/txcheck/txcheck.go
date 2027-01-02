//go:build go1.28

// Package txcheck checks how callers use managed transaction callbacks.
package txcheck

import (
	"go/analysis"
	"go/ast"
	"go/token"
	"go/types"
)

// Analyzer checks inline callbacks passed to crdbpgx.
var Analyzer = &analysis.Analyzer{
	Name: "crdbpgxtx",
	Doc:  "use the transaction provided by crdbpgx and let the library finish it",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if ast.IsGenerated(file) {
			continue
		}
		for node := range ast.Preorder(file) {
			call, ok := node.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				continue
			}
			fn, ok := ast.Unparen(call.Args[len(call.Args)-1]).(*ast.FuncLit)
			if !ok {
				continue
			}
			sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
			if !ok {
				continue
			}
			selection := pass.TypesInfo.Selections[sel]
			if selection == nil {
				continue
			}
			obj := selection.Obj()
			if obj.Pkg() == nil || obj.Pkg().Path() != "github.com/sumup/crdbpgx" {
				continue
			}
			switch obj.Name() {
			case "InTx", "InTxFunc":
				outer := sel.X
				if selection.Kind() == types.MethodExpr {
					outer = call.Args[0]
				}
				checkTx(pass, outer, fn)
			case "SendBatchFunc":
				checkBatch(pass, fn)
			}
		}
	}
	return nil, nil
}

// Unwrap explicit type arguments, for example runner.Query[User](...).
func method(info *types.Info, call *ast.CallExpr) *ast.SelectorExpr {
	fun := ast.Unparen(call.Fun)
	if index, ok := fun.(*ast.IndexExpr); ok {
		fun = ast.Unparen(index.X)
	}
	sel, ok := fun.(*ast.SelectorExpr)
	if !ok || info.Selections[sel] == nil || info.Selections[sel].Kind() != types.MethodVal {
		return nil
	}
	return sel
}

func checkTx(pass *analysis.Pass, outer ast.Expr, fn *ast.FuncLit) {
	info := pass.TypesInfo
	var tx types.Object
	if names := fn.Type.Params.List[0].Names; len(names) == 1 {
		tx = info.Defs[names[0]]
	}
	for node := range ast.Preorder(fn.Body) {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			continue
		}
		sel := method(info, call)
		if sel == nil {
			continue
		}
		switch sel.Sel.Name {
		case "Commit", "Rollback":
			if id, ok := ast.Unparen(sel.X).(*ast.Ident); ok && tx != nil && info.Uses[id] == tx {
				pass.ReportRangef(sel, "transaction callback must not call %s on its transaction", sel.Sel.Name)
			}
		case "Exec", "Query", "QueryRow", "SendBatch", "CopyFrom",
			"InTx", "Acquire", "AcquireFunc", "InTxFunc", "QueryFunc", "QueryRowFunc", "ExecFunc", "SendBatchFunc":
			if sameReceiver(info, sel.X, outer) {
				pass.ReportRangef(sel, "use the transaction callback argument instead of the outer database handle for %s", sel.Sel.Name)
			}
		}
	}
}

// Only match the same variable or field path. Two repositories can share
// a field declaration without referring to the same pool.
func sameReceiver(info *types.Info, a, b ast.Expr) bool {
	switch x := ast.Unparen(a).(type) {
	case *ast.Ident:
		y, ok := ast.Unparen(b).(*ast.Ident)
		return ok && info.Uses[x] != nil && info.Uses[x] == info.Uses[y]
	case *ast.SelectorExpr:
		y, ok := ast.Unparen(b).(*ast.SelectorExpr)
		return ok && info.Uses[x.Sel] == info.Uses[y.Sel] && sameReceiver(info, x.X, y.X)
	}
	return false
}

// SendBatchFunc may invoke the factory again. A batch allocated outside
// the factory would carry the previous attempt's queries and results.
func checkBatch(pass *analysis.Pass, fn *ast.FuncLit) {
	info := pass.TypesInfo
	// A factory can assign a fresh batch to an outer variable on each attempt.
	assigned := make(map[types.Object]bool)
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.FuncLit:
			return false
		case *ast.AssignStmt:
			for _, lhs := range n.Lhs {
				if id, ok := lhs.(*ast.Ident); ok {
					assigned[info.Uses[id]] = true
				}
			}
		case *ast.ReturnStmt:
			if len(n.Results) != 1 {
				return true
			}
			result := ast.Unparen(n.Results[0])
			if addr, ok := result.(*ast.UnaryExpr); ok && addr.Op == token.AND {
				result = ast.Unparen(addr.X)
			}
			id, ok := result.(*ast.Ident)
			if !ok {
				return true
			}
			v, ok := info.Uses[id].(*types.Var)
			if !ok || assigned[v] || (v.Pos() >= fn.Pos() && v.Pos() < fn.End()) {
				return true
			}
			pass.ReportRangef(id, "create a fresh batch inside the SendBatchFunc callback for each attempt")
		}
		return true
	})
}
