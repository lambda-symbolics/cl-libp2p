use futures::{AsyncReadExt, AsyncWriteExt, StreamExt};
use libp2p::{StreamProtocol, SwarmBuilder, noise, swarm::SwarmEvent, tcp, yamux};
use std::{error::Error, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    tokio::time::timeout(Duration::from_secs(30), run()).await?
}

async fn run() -> Result<(), Box<dyn Error>> {
    let mut swarm = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_behaviour(|_| libp2p_stream::Behaviour::new())?
        .build();
    let mut control = swarm.behaviour().new_control();
    let mut incoming = control.accept(StreamProtocol::new("/cl-libp2p/test/1"))?;
    swarm.listen_on("/ip4/127.0.0.1/tcp/0".parse()?)?;
    let exchange = async {
        let (peer, mut stream) = incoming.next().await.ok_or("listener closed")?;
        let mut request = [0; 3];
        stream.read_exact(&mut request).await?;
        assert_eq!(request, [0, 128, 255]);
        stream.write_all(&[255, 128, 0]).await?;
        let mut back = control
            .open_stream(peer, StreamProtocol::new("/cl-libp2p/back/1"))
            .await?;
        back.write_all(&[42]).await?;
        let mut answer = [0];
        back.read_exact(&mut answer).await?;
        assert_eq!(answer, [43]);
        Ok(())
    };
    tokio::pin!(exchange);
    loop {
        tokio::select! {
            result = &mut exchange => return result,
            event = swarm.select_next_some() => {
                if let SwarmEvent::NewListenAddr { address, .. } = event {
                    println!("{address}/p2p/{}", swarm.local_peer_id());
                }
            }
        }
    }
}
