// Route coordinates always run from the output socket to the input socket.
// Work in diagram space so zooming needs no per-edge layout or DOM measurements.
function arrow(x,y,dx,dy) {
  return {x,y,dx,dy,transform:`translate(${x} ${y}) rotate(${Math.atan2(dy,dx)*180/Math.PI})`}
}

// Several column edges can share a track. Keep just one head per stretch
// of that track, giving the selected lineage first choice of positions.
export function spaceArrows(wires,selected) {
  const places=new Map()
  function show({tips}) {
    for(const tip of tips) {
      const {x,y,dx,dy}=tip
      const horizontal=Math.abs(dx)>=Math.abs(dy)
      const axis=horizontal?x:y, lane=horizontal?y:x
      const cell=Math.floor(axis/140), row=Math.floor(lane/16)
      const direction=(horizontal?'h':'v')+Math.sign(horizontal?dx:dy)
      let crowded=false
      for(let r=row-1;r<=row+1 && !crowded;r++) {
        for(let c=cell-1;c<=cell+1;c++) {
          const other=places.get(direction+':'+r+':'+c)
          if(other && Math.abs(other.axis-axis)<140 && Math.abs(other.lane-lane)<16) {
            crowded=true
            break
          }
        }
      }
      if(!crowded) places.set(direction+':'+row+':'+cell,{axis,lane})
      tip.hidden=crowded
    }
  }
  for(const wire of wires) if(selected.has(wire)) show(wire)
  for(const wire of wires) if(!selected.has(wire)) show(wire)
}

function directions(points) {
  const segments=[]
  let length=0
  for(let i=1;i<points.length;i++){
    const a=points[i-1],b=points[i],dx=b.x-a.x,dy=b.y-a.y
    const size=Math.hypot(dx,dy)
    const gap=Math.min(24,size/2)
    if(size>=24) segments.push({a,dx,dy,size,start:length,gap})
    length+=size
  }
  const tips=[]
  if(!segments.length) return tips
  // Keep the head clear of socket circles and corners. A long wire can
  // cross several columns before arriving at its destination.
  const count=Math.min(8,1+Math.floor(length/360))
  let previous=-Infinity
  for(let i=0;i<count;i++){
    const target=length*(i+.55)/count
    let best,distance=Infinity
    for(const segment of segments){
      const {start,size,gap}=segment
      const at=Math.max(start+gap,Math.min(start+size-gap,target))
      const delta=Math.abs(target-at)
      if(delta<distance && at-previous>120){
        best={segment,at}
        distance=delta
      }
    }
    if(!best) continue
    const {a,dx,dy,size,start}=best.segment
    const t=(best.at-start)/size
    tips.push(arrow(a.x+t*dx,a.y+t*dy,dx,dy))
    previous=best.at
  }
  return tips
}

export function route(edge,positions) {
  const points=edge.routePoints
  if(!points?.length) return {path:'',tips:[]}
  const a=positions.get(edge.from), b=positions.get(edge.to)
  if(!a && !b) return {
    path:'M'+points.map(p=>p.x+','+p.y).join(' L'),
    tips:directions(points)
  }
  const x=points[0].x+(a?.dx||0),y=points[0].y+(a?.dy||0)
  const u=points.at(-1).x+(b?.dx||0),w=points.at(-1).y+(b?.dy||0)
  const gap=u<x?Math.max(50,(x-u)/2):(u-x)/2
  // A moved endpoint produces a symmetric cubic. Its tangent at t=1/2 is
  // parallel to (u-x-gap, w-y), including a wire that now travels left.
  return {
    path:`M${x} ${y}C${x+gap} ${y} ${u-gap} ${w} ${u} ${w}`,
    tips:Math.hypot(u-x,w-y)<24?[]:[arrow((x+u)/2,(y+w)/2,u-x-gap,w-y)]
  }
}
