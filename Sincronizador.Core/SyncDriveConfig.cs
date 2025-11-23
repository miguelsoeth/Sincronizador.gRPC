using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Sincronizador.Core
{
    public class SyncDriveConfig
    {
        public string NodeId { get; set; }
        public string SyncFolder { get; set; }
        public string PeerAddress { get; set; }
    }
}
