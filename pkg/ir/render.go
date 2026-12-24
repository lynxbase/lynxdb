package ir

import "strings"

// Render draws the plan as an indented operator tree, root first, with
// subquery plans nested under the operator that evaluates them.
func Render(p *Plan) string {
	var b strings.Builder
	renderNode(&b, p.Root, "", "")
	return b.String()
}

func renderNode(b *strings.Builder, n Node, first, rest string) {
	b.WriteString(first + n.Label() + "\n")
	var subs []*Subquery
	for _, e := range NodeExprs(n) {
		WalkExpr(e, func(x Expr) bool {
			if sq, ok := x.(*Subquery); ok {
				subs = append(subs, sq)
			}
			return true
		})
	}
	if w, ok := n.(*With); ok {
		total := len(subs) + len(w.CTEs) + 1
		i := 0
		for _, sq := range subs {
			i++
			branch, cont := "├─ ", "│  "
			if i == total {
				branch, cont = "└─ ", "   "
			}
			b.WriteString(rest + branch + "subquery " + sq.String() + "\n")
			renderNode(b, sq.Plan, rest+cont+"└─ ", rest+cont+"   ")
		}
		for _, cte := range w.CTEs {
			i++
			branch, cont := "├─ ", "│  "
			if i == total {
				branch, cont = "└─ ", "   "
			}
			tag := ""
			if cte.Materialized {
				tag = " [materialized]"
			}
			b.WriteString(rest + branch + "cte " + QuoteName(cte.Name) + tag + "\n")
			renderNode(b, cte.Plan, rest+cont+"└─ ", rest+cont+"   ")
		}
		renderNode(b, w.Body, rest+"└─ ", rest+"   ")
		return
	}
	children := n.Inputs()
	total := len(subs) + len(children)
	i := 0
	for _, sq := range subs {
		i++
		branch, cont := "├─ ", "│  "
		if i == total {
			branch, cont = "└─ ", "   "
		}
		b.WriteString(rest + branch + "subquery " + sq.String() + "\n")
		renderNode(b, sq.Plan, rest+cont+"└─ ", rest+cont+"   ")
	}
	for _, c := range children {
		i++
		if i == total {
			renderNode(b, c, rest+"└─ ", rest+"   ")
		} else {
			renderNode(b, c, rest+"├─ ", rest+"│  ")
		}
	}
}
